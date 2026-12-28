import hashlib
import json
import logging
import os
import re
import threading
from urllib.error import HTTPError, URLError
from urllib.request import ProxyHandler, Request, build_opener

from .common import APIError, FEATURES, dump, finite, read, shape
from .http import server

LOG = logging.getLogger(__name__)
COMPONENT_HOST = os.environ.get("HW6_COMPONENT_HOST", "model-host")
CONTROL_PORT = 8099
BASE_PORT = 8100
OPENER = build_opener(ProxyHandler({}))


def http_json(url, per_call=2, data=None, headers=None):
    if data is not None:
        headers = {"Content-Type": "application/json", **(headers or {})}
    request = Request(url, data=None if data is None else dump(data).encode(), headers=headers or {})
    with OPENER.open(request, timeout=per_call) as response:
        return json.load(response)


def file_info(path):
    data = path.read_bytes()
    return {"sha256": hashlib.sha256(data).hexdigest(), "bytes": len(data)}


def safe_part(part):
    return isinstance(part, str) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", part) is not None


def version_folder(root, model_name, version):
    if not safe_part(model_name) or not safe_part(version):
        raise APIError("model_not_found", 404)
    folder = root / model_name / version
    if not folder.is_dir():
        raise APIError("model_not_found", 404)
    return folder


def file_entry_mismatch(expected, info):
    if isinstance(expected, str):
        return None if expected == info["sha256"] else "sha256_str_mismatch"
    if not isinstance(expected, dict):
        return f"entry_not_dict:{type(expected).__name__}"
    if expected.get("sha256") != info["sha256"]:
        return "sha256_mismatch" if "sha256" in expected else "sha256_missing"
    if "bytes" in expected and expected["bytes"] != info["bytes"]:
        return "bytes_mismatch"
    if "size" in expected and expected["size"] != info["bytes"]:
        return "size_mismatch"
    return None


def file_entry_matches(expected, info):
    return file_entry_mismatch(expected, info) is None


def verify_bundle(folder, load=True):
    try:
        manifest = read(folder / "manifest.json")
        schema_doc = read(folder / "schema.json")
        schema = schema_doc["feature_order"] if "feature_order" in schema_doc else schema_doc["features"]
        files = manifest["files"]
        entries = list(folder.iterdir())
        model_version = manifest["model_version"]
        version_ok = (
            isinstance(model_version, (str, int))
            and not isinstance(model_version, bool)
            and str(model_version) == folder.name
        )
        if not isinstance(files, dict):
            raise ValueError(f"manifest files is not a dict ({type(files).__name__})")
        if manifest["model_name"] != folder.parent.name:
            raise ValueError(f"model_name mismatch (folder={folder.parent.name})")
        if not version_ok:
            raise ValueError(f"model_version mismatch (folder={folder.name}, type={type(model_version).__name__})")
        if len(entries) != 3:
            raise ValueError(f"expected 3 bundle entries, found {len(entries)}")
        non_files = [item.name for item in entries if not item.is_file()]
        if non_files:
            raise ValueError(f"non-file or dangling bundle entries: {sorted(non_files)}")
        expected_names = {item.name for item in entries} - {"manifest.json"}
        if set(files) != expected_names:
            raise ValueError(f"manifest files keys {sorted(files)} != {sorted(expected_names)}")
        actual_files = {}
        for name, expected in files.items():
            if not isinstance(name, str):
                raise ValueError("Malformed manifest file entry")
            info = file_info(folder / name)
            reason = file_entry_mismatch(expected, info)
            if reason is not None:
                raise ValueError(f"{reason} for {name}")
            actual_files[name] = info
    except (ValueError, TypeError, KeyError, OSError) as exc:
        raise APIError("missing_artifact", 404, str(exc)) from exc

    if (
        not isinstance(schema, list) or not schema
        or any(name not in FEATURES for name in schema) or len(set(schema)) != len(schema)
    ):
        raise APIError("incompatible_model", 409)
    signature = {**actual_files, "manifest.json": file_info(folder / "manifest.json")}
    if not load:
        return manifest, schema, signature

    try:
        if "weights.json" in files:
            weights = read(folder / "weights.json")
            if not isinstance(weights, dict):
                raise ValueError("weights.json must be an object")
            bias = weights.get("bias", weights.get("intercept", 0.0))
            raw_coef = None
            for key in ("coefficients", "weights", "coef"):
                if key in weights:
                    raw_coef = weights[key]
                    break
            if raw_coef is None:
                raise KeyError("coefficients")
            if isinstance(raw_coef, dict):
                if set(raw_coef) != set(schema):
                    raise APIError("incompatible_model", 409)
                coefficients = [raw_coef[name] for name in schema]
            elif isinstance(raw_coef, list):
                coefficients = raw_coef
            else:
                raise TypeError("coefficients must be a list or mapping")
            if len(coefficients) != len(schema):
                raise APIError("incompatible_model", 409)
            if not all(map(finite, [bias, *coefficients])):
                raise APIError("nan_value", 422)

            def predict(features):
                return bias + sum(coef * val for coef, val in zip(coefficients, features))
        else:
            from .train import estimate
            artifact = read(folder / "ridge.json")
            if (schema != list(FEATURES) or artifact["format"] != "hw6-ridge-v1"
                    or len(artifact["coefficients"]) != 6):
                raise APIError("incompatible_model", 409)
            if not all(map(finite, artifact["coefficients"])):
                raise APIError("nan_value", 422)

            def predict(features):
                return estimate(artifact, features)
    except (ValueError, TypeError, KeyError, OSError) as exc:
        raise APIError("missing_artifact", 404, str(exc)) from exc
    return manifest, schema, signature, predict


def call_model(address, features, request_id=None):
    headers = {"X-HW6-Request-Id": request_id} if request_id is not None else {}
    try:
        result = http_json(
            f"http://{address}/predict", per_call=0.75, data={"features": features}, headers=headers,
        )
        value = result["value"]
    except HTTPError as exc:
        if exc.code == 409:
            raise APIError("incompatible_model", 409) from exc
        if exc.code == 422:
            raise APIError("nan_value", 422) from exc
        raise APIError("model_unavailable", 503) from exc
    except (OSError, URLError, ValueError, KeyError, TypeError) as exc:
        raise APIError("model_unavailable", 503) from exc
    if not finite(value) or value < 0:
        raise APIError("nan_value", 422)
    return float(value)


class Registry:
    def __init__(self, models):
        self.models = models
        self.control = f"http://{COMPONENT_HOST}:{CONTROL_PORT}"

    def components(self):
        try:
            return http_json(self.control + "/components")["components"]
        except (OSError, ValueError, KeyError) as exc:
            raise APIError("model_unavailable", 503) from exc

    def address(self, name, version):
        try:
            data = http_json(self.control + "/component", data={"name": name, "version": version})
            return data["address"]
        except HTTPError as exc:
            code = json.load(exc)["error"]["code"]
            raise APIError(code, exc.code) from exc
        except (OSError, ValueError, KeyError) as exc:
            raise APIError("model_unavailable", 503) from exc


class ModelHost:
    def __init__(self, root):
        self.root = root
        self.listeners = {}
        self.lock = threading.Lock()

    def register(self, name, version):
        folder = version_folder(self.root, name, version)
        with self.lock:
            identity = (name, version)
            _, _, signature = verify_bundle(folder, load=False)
            entry = self.listeners.get(identity)
            if entry and entry["signature"] == signature:
                return entry["address"]
            _, schema, signature, predict = verify_bundle(folder)

            def inference(method, path, query, body):
                if method != "POST" or path != "/predict":
                    raise APIError("invalid_request")
                vector = body.get("features") if shape(body, "features") else None
                if not isinstance(vector, list) or len(vector) != len(schema) or not all(map(finite, vector)):
                    raise APIError("incompatible_model", 409)
                value = predict(vector)
                if not finite(value):
                    raise APIError("nan_value", 422)
                return 200, {"value": max(0.0, value)}

            if entry:
                # The address is stable even if an operator replaces the bundle.
                entry.update(signature=signature, inference=inference)
            else:
                port = BASE_PORT + len(self.listeners)
                entry = {"inference": inference, "signature": signature, "address": f"{COMPONENT_HOST}:{port}"}
                listener = server("0.0.0.0", port, lambda *args: entry["inference"](*args))
                self.listeners[identity] = entry
                threading.Thread(target=listener.serve_forever, daemon=True).start()
            return entry["address"]

    def dispatch(self, method, path, query, body):
        if method == "POST" and path == "/component" and shape(body, "name version"):
            return 200, {"address": self.register(body["name"], body["version"])}
        if method == "GET" and path == "/live":
            return 200, {"status": "ok"}
        if method == "GET" and path == "/components":
            components = {}
            for folder in sorted(self.root.glob("*/*/manifest.json")):
                name, version = folder.parent.parent.name, folder.parent.name
                if safe_part(name) and safe_part(version):
                    try:
                        address = self.register(name, version)
                    except APIError:
                        LOG.debug("Skipping invalid bundle: %s/%s", name, version)
                    except Exception:
                        LOG.warning("Skipping unexpected bundle error: %s/%s", name, version, exc_info=True)
                    else:
                        components.setdefault(name, {})[version] = address
            return 200, {"components": components}
        raise APIError("invalid_request")
