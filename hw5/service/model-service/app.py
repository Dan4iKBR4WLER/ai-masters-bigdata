from __future__ import annotations

import hashlib
import json
import os
import tempfile
import urllib.request
from pathlib import Path
from typing import Any

import joblib
import mlflow
import pandas as pd
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from mlflow.exceptions import MlflowException
from mlflow.tracking import MlflowClient

MLFLOW_URI = os.environ.get("MLFLOW_TRACKING_URI", "http://mlflow:5000")
S3_ENDPOINT = os.environ.get("MLFLOW_S3_ENDPOINT_URL", "http://seaweedfs:8333")
S3_ACCESS_KEY = os.environ.get("AWS_ACCESS_KEY_ID", "local-hw4")
S3_SECRET_KEY = os.environ.get("AWS_SECRET_ACCESS_KEY", "local-hw4-only")

ALLOWED_MODELS = {"hw4-logistic", "hw4-boosting"}
EXPECTED_FEATURES = [
    "order_count_90d",
    "total_amount_90d",
    "average_order_amount_90d",
    "days_since_last_order",
    "distinct_stock_codes_90d",
    "return_rate_90d",
    "order_count_30d",
    "total_amount_30d",
]

os.environ["MLFLOW_TRACKING_URI"] = MLFLOW_URI
os.environ["MLFLOW_S3_ENDPOINT_URL"] = S3_ENDPOINT
os.environ["AWS_ACCESS_KEY_ID"] = S3_ACCESS_KEY
os.environ["AWS_SECRET_ACCESS_KEY"] = S3_SECRET_KEY
os.environ["AWS_DEFAULT_REGION"] = "us-east-1"

mlflow.set_tracking_uri(MLFLOW_URI)
client = MlflowClient(tracking_uri=MLFLOW_URI)

app = FastAPI(title="hw5-model-service")
_MODEL_CACHE: dict[tuple[str, str], tuple[Any, list[str]]] = {}


def _err(status_code: int, code: str, message: str) -> JSONResponse:
    return JSONResponse(status_code=status_code, content={"error": {"code": code, "message": message}})


@app.exception_handler(RequestValidationError)
async def validation_exception_handler(request: Request, exc: RequestValidationError):
    return _err(400, "invalid_request", "Malformed JSON or invalid request payload")


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


class ModelError(Exception):
    def __init__(self, status_code: int, code: str, message: str):
        self.status_code = status_code
        self.code = code
        self.message = message
        super().__init__(message)


def _extract_schema_features(schema: dict[str, Any]) -> list[str]:
    if isinstance(schema.get("feature_order"), list):
        return [str(x) for x in schema["feature_order"]]
    if isinstance(schema.get("features"), list):
        out: list[str] = []
        for f in schema["features"]:
            if isinstance(f, dict) and "name" in f:
                out.append(str(f["name"]))
            elif isinstance(f, str):
                out.append(f)
        return out
    return []


def _verify_manifest(manifest: dict[str, Any], base_dir: Path) -> None:
    files = manifest.get("files")
    if isinstance(files, dict):
        for rel_path, meta in files.items():
            expected_hash = meta.get("sha256") if isinstance(meta, dict) else str(meta)
            target_f = base_dir / rel_path
            if not target_f.is_file() or _sha256_file(target_f) != expected_hash:
                raise ModelError(409, "incompatible_model", f"Artifact hash mismatch: {rel_path}")
    elif isinstance(files, list):
        for entry in files:
            target_f = base_dir / entry["path"]
            if not target_f.is_file() or _sha256_file(target_f) != entry["sha256"]:
                raise ModelError(409, "incompatible_model", f"Artifact hash mismatch: {entry['path']}")


def _check_mlflow_available() -> None:
    try:
        with urllib.request.urlopen(f"{MLFLOW_URI}/health", timeout=2.0) as resp:
            if resp.status != 200:
                raise ModelError(503, "model_unavailable", f"MLflow health HTTP {resp.status}")
    except ModelError:
        raise
    except Exception as exc:
        raise ModelError(503, "model_unavailable", f"MLflow unavailable: {exc}") from exc


def _load_model(model_name: str, model_version: str) -> tuple[Any, list[str]]:
    _check_mlflow_available()
    key = (model_name, model_version)
    if key in _MODEL_CACHE:
        return _MODEL_CACHE[key]

    if model_name not in ALLOWED_MODELS:
        raise ModelError(404, "model_not_found", f"Unknown model: {model_name}")

    try:
        mv = client.get_model_version(name=model_name, version=model_version)
    except MlflowException as exc:
        err_str = str(exc)
        if "RESOURCE_DOES_NOT_EXIST" in err_str or "not found" in err_str.lower():
            raise ModelError(404, "model_not_found", f"Model {model_name} v{model_version} not found") from exc
        raise ModelError(503, "model_unavailable", f"MLflow error: {exc}") from exc
    except Exception as exc:
        raise ModelError(503, "model_unavailable", f"MLflow unreachable: {exc}") from exc

    run_id = mv.run_id
    try:
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            try:
                manifest_p = Path(client.download_artifacts(run_id, "model/manifest.json", str(tmp)))
                schema_p = Path(client.download_artifacts(run_id, "model/schema.json", str(tmp)))
                pipe_p = Path(client.download_artifacts(run_id, "model/pipeline.joblib", str(tmp)))
            except Exception:
                manifest_p = Path(client.download_artifacts(run_id, "manifest.json", str(tmp)))
                schema_p = Path(client.download_artifacts(run_id, "schema.json", str(tmp)))
                pipe_p = Path(client.download_artifacts(run_id, "pipeline.joblib", str(tmp)))

            manifest = json.loads(manifest_p.read_text(encoding="utf-8"))
            schema = json.loads(schema_p.read_text(encoding="utf-8"))

            _verify_manifest(manifest, manifest_p.parent)

            schema_features = _extract_schema_features(schema)
            if schema_features != EXPECTED_FEATURES:
                raise ModelError(409, "incompatible_model", "Model feature schema does not match hw4-serving-v1")

            pipeline = joblib.load(pipe_p)
    except ModelError:
        raise
    except Exception as exc:
        raise ModelError(503, "model_unavailable", f"Failed to load model artifacts: {exc}") from exc

    _MODEL_CACHE[key] = (pipeline, schema_features)
    return pipeline, schema_features


@app.get("/health")
def health():
    try:
        _check_mlflow_available()
        return {"status": "ok"}
    except ModelError as exc:
        return _err(exc.status_code, exc.code, exc.message)


@app.post("/predict")
async def predict(request: Request):
    try:
        payload = await request.json()
    except Exception:
        return _err(400, "invalid_request", "Invalid JSON body")

    if not isinstance(payload, dict):
        return _err(400, "invalid_request", "Request body must be a JSON object")

    model_name = payload.get("model_name")
    model_version = payload.get("model_version")
    features = payload.get("features")

    if not isinstance(model_name, str) or not model_name.strip():
        return _err(400, "invalid_request", "model_name must be a non-empty string")
    if isinstance(model_version, bool) or not isinstance(model_version, (str, int)) or not str(model_version).strip():
        return _err(400, "invalid_request", "model_version must be a non-empty string or int")
    if not isinstance(features, dict):
        return _err(400, "invalid_request", "features must be a JSON object")

    for fname in EXPECTED_FEATURES:
        if fname not in features:
            return _err(409, "incompatible_model", f"Missing feature {fname}")

    try:
        pipeline, feature_order = _load_model(model_name.strip(), str(model_version).strip())
    except ModelError as exc:
        return _err(exc.status_code, exc.code, exc.message)

    try:
        row = {}
        for fname in feature_order:
            val = features[fname]
            if isinstance(val, bool):
                return _err(400, "invalid_request", f"Feature {fname} cannot be boolean")
            row[fname] = float(val)
        X = pd.DataFrame([row], columns=feature_order, dtype="float64")
        probs = pipeline.predict_proba(X)
        est = pipeline.steps[-1][1] if hasattr(pipeline, "steps") else pipeline
        classes = list(getattr(est, "classes_", [0, 1]))
        pos_idx = classes.index(1) if 1 in classes else (len(classes) - 1)
        prob = float(probs[0, pos_idx])
        prob = min(max(prob, 0.0), 1.0)
    except Exception as exc:
        return _err(409, "incompatible_model", f"Model inference failed: {exc}")

    return {"probability": prob}
