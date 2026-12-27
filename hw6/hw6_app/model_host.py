from __future__ import annotations

import json
import math
import os
import threading
import time
from pathlib import Path
from typing import Any

import joblib
import numpy as np

from hw6_app.common import JsonHandlerBase, model_bundle_hash, run_http_server
from hw6_app.train import DemandRidgeForecaster


class LoadedVersion:
    def __init__(self, model_name: str, model_version: str, model_dir: Path) -> None:
        self.model_name = model_name
        self.model_version = model_version
        self.model_dir = model_dir
        self.feature_order: list[str] = []
        self.kind: str = ""
        self.artifact: Any = None
        self.bundle_hash: str = ""
        self.reload()

    def reload(self) -> None:
        schema = json.loads((self.model_dir / "schema.json").read_text(encoding="utf-8"))
        self.feature_order = list(schema["feature_order"])
        weights_p = self.model_dir / "weights.json"
        model_json_p = self.model_dir / "model.json"
        joblib_p = self.model_dir / "pipeline.joblib"
        if weights_p.is_file():
            self.kind = "weights"
            self.artifact = json.loads(weights_p.read_text(encoding="utf-8"))
        elif model_json_p.is_file():
            self.kind = "demand_ridge"
            self.artifact = DemandRidgeForecaster.from_dict(
                json.loads(model_json_p.read_text(encoding="utf-8"))
            )
        elif joblib_p.is_file():
            self.kind = "joblib"
            self.artifact = joblib.load(joblib_p)
        else:
            raise FileNotFoundError(f"No supported artifact in {self.model_dir}")
        manifest_p = self.model_dir / "manifest.json"
        if manifest_p.is_file():
            self.bundle_hash = model_bundle_hash(self.model_dir)
        else:
            self.bundle_hash = str(time.time())

    def predict(self, features: list[float]) -> float:
        if len(features) != len(self.feature_order):
            raise ValueError(f"expected {len(self.feature_order)} features, got {len(features)}")
        if self.kind == "weights":
            bias = float(self.artifact.get("bias", 0.0))
            coefs = self.artifact["coefficients"]
            if len(coefs) != len(features):
                raise ValueError("weights length mismatch")
            val = bias + sum(float(c) * float(x) for c, x in zip(coefs, features))
            return max(0.0, float(val))
        if self.kind == "demand_ridge":
            arr = np.asarray([features], dtype=np.float64)
            return max(0.0, float(self.artifact.predict(arr)[0]))
        arr = np.asarray([features], dtype=np.float64)
        return max(0.0, float(self.artifact.predict(arr)[0]))


class ComponentRegistry:
    def __init__(self, models_dir: Path, advertise_host: str, base_port: int) -> None:
        self.models_dir = models_dir
        self.advertise_host = advertise_host
        self.next_port = base_port
        self._lock = threading.Lock()
        self._entries: dict[tuple[str, str], dict[str, Any]] = {}

    def _make_handler(self, version_ref: dict[str, Any]):
        class VersionPredictHandler(JsonHandlerBase):
            def do_GET(self):
                if self.path == "/health":
                    v: LoadedVersion = version_ref["version"]
                    self.send_json(
                        200,
                        {
                            "status": "ok",
                            "model_name": v.model_name,
                            "model_version": v.model_version,
                            "feature_order": v.feature_order,
                        },
                    )
                    return
                self.send_error_json(404, "not_found", "unknown endpoint")

            def do_POST(self):
                if self.path != "/predict":
                    self.send_error_json(404, "not_found", "unknown endpoint")
                    return
                body, err = self.read_json_body()
                if err or not isinstance(body, dict) or set(body.keys()) != {"features"}:
                    self.send_error_json(409, "incompatible_model", "body must contain exact key 'features'")
                    return
                feats = body.get("features")
                if not isinstance(feats, list):
                    self.send_error_json(409, "incompatible_model", "features must be a list")
                    return
                cleaned: list[float] = []
                for x in feats:
                    if isinstance(x, bool) or not isinstance(x, (int, float)) or not math.isfinite(float(x)):
                        self.send_error_json(409, "incompatible_model", "features must be finite numbers")
                        return
                    cleaned.append(float(x))
                v: LoadedVersion = version_ref["version"]
                try:
                    val = v.predict(cleaned)
                except ValueError as exc:
                    self.send_error_json(409, "incompatible_model", str(exc))
                    return
                except Exception as exc:
                    self.send_error_json(500, "evaluation_error", str(exc))
                    return
                if not math.isfinite(val) or val < 0.0:
                    self.send_error_json(422, "nan_value", "non-finite or negative prediction")
                    return
                self.send_json(200, {"value": val})

        return VersionPredictHandler

    def _discover_dirs(self) -> dict[tuple[str, str], Path]:
        found: dict[tuple[str, str], Path] = {}
        if not self.models_dir.is_dir():
            return found
        for mdir in sorted(self.models_dir.iterdir()):
            if not mdir.is_dir() or mdir.name.startswith("."):
                continue
            for vdir in sorted(mdir.iterdir()):
                if not vdir.is_dir() or vdir.name.startswith("."):
                    continue
                if not (vdir / "schema.json").is_file():
                    continue
                if not any(
                    (vdir / fname).is_file()
                    for fname in ("weights.json", "model.json", "pipeline.joblib")
                ):
                    continue
                found[(mdir.name, vdir.name)] = vdir
        return found

    def sync(self) -> dict[str, dict[str, str]]:
        discovered = self._discover_dirs()
        with self._lock:
            # Remove vanished versions
            for key in list(self._entries.keys()):
                if key not in discovered:
                    entry = self._entries.pop(key)
                    try:
                        entry["server"].shutdown()
                        entry["server"].server_close()
                    except Exception:
                        pass
            # Add or reload versions
            for key, vdir in discovered.items():
                mname, mver = key
                if key in self._entries:
                    entry = self._entries[key]
                    try:
                        manifest_p = vdir / "manifest.json"
                        cur_hash = model_bundle_hash(vdir) if manifest_p.is_file() else ""
                        if cur_hash and cur_hash != entry["version"].bundle_hash:
                            entry["version"].reload()
                    except Exception:
                        pass
                else:
                    try:
                        loaded = LoadedVersion(mname, mver, vdir)
                    except Exception:
                        continue
                    port = self.next_port
                    self.next_port += 1
                    ref = {"version": loaded, "port": port}
                    server = run_http_server("0.0.0.0", port, self._make_handler(ref))
                    thread = threading.Thread(target=server.serve_forever, daemon=True)
                    thread.start()
                    ref["server"] = server
                    ref["thread"] = thread
                    self._entries[key] = ref
            return self._snapshot_locked()

    def _snapshot_locked(self) -> dict[str, dict[str, str]]:
        out: dict[str, dict[str, str]] = {}
        for (mname, mver), entry in sorted(self._entries.items()):
            out.setdefault(mname, {})[mver] = f"{self.advertise_host}:{entry['port']}"
        return out

    def snapshot(self) -> dict[str, dict[str, str]]:
        with self._lock:
            return self._snapshot_locked()


def main() -> None:
    models_dir = Path(os.environ.get("HW6_MODELS_DIR", "/models"))
    advertise_host = os.environ.get("HW6_MODEL_HOST", "model-host")
    base_port = int(os.environ.get("HW6_MODEL_BASE_PORT", "8100"))
    control_port = int(os.environ.get("HW6_MODEL_CONTROL_PORT", "8099"))

    registry = ComponentRegistry(models_dir, advertise_host, base_port)
    registry.sync()

    def watcher():
        while True:
            time.sleep(0.5)
            try:
                registry.sync()
            except Exception:
                pass

    threading.Thread(target=watcher, daemon=True).start()

    class ControlHandler(JsonHandlerBase):
        def do_GET(self):
            if self.path == "/health":
                self.send_json(200, {"status": "ok"})
                return
            if self.path == "/components":
                comps = registry.sync()
                self.send_json(200, {"components": comps})
                return
            self.send_error_json(404, "not_found", "unknown endpoint")

        def do_POST(self):
            if self.path == "/reload":
                comps = registry.sync()
                self.send_json(200, {"components": comps})
                return
            self.send_error_json(404, "not_found", "unknown endpoint")

    server = run_http_server("0.0.0.0", control_port, ControlHandler)
    server.serve_forever()


if __name__ == "__main__":
    main()
