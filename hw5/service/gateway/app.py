from __future__ import annotations

import json
import os
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx
import psycopg2
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

POSTGRES_DSN = os.environ.get("POSTGRES_DSN", "postgresql://airflow:airflow@postgres:5432/airflow")
FEATURE_SERVICE_URL = os.environ.get("FEATURE_SERVICE_URL", "http://feature-service:8081")
MODEL_SERVICE_URL = os.environ.get("MODEL_SERVICE_URL", "http://model-service:8082")
MODELS_CONFIG_PATH = Path(os.environ.get("MODELS_CONFIG_PATH", "/app/config/models.json"))

ALLOWED_MODELS = {"hw4-logistic", "hw4-boosting"}


def _err(status_code: int, code: str, message: str) -> JSONResponse:
    return JSONResponse(status_code=status_code, content={"error": {"code": code, "message": message}})


def _normalize_date(as_of: Any) -> str | None:
    if not isinstance(as_of, str) or not as_of.strip():
        return None
    val = as_of.strip()
    for fmt in ("%Y-%m-%d", "%Y-%m-%dT%H:%M:%S"):
        try:
            dt = datetime.strptime(val, fmt)
            if dt.strftime(fmt) == val:
                return val[:10]
        except ValueError:
            continue
    return None


def _get_conn():
    return psycopg2.connect(POSTGRES_DSN)


def _init_db() -> None:
    cfg = json.loads(MODELS_CONFIG_PATH.read_text(encoding="utf-8"))
    def_m = cfg.get("default_model", "hw4-logistic")
    if isinstance(def_m, dict):
        def_name = str(def_m.get("model_name", "hw4-logistic"))
        def_ver = str(def_m.get("model_version", "1"))
        def_act = str(def_m.get("activation_id", "hw5-default-init"))
    else:
        def_name = str(def_m)
        def_ver = str(cfg.get("default_version", "1"))
        def_act = "hw5-default-init"
    def_state = str(uuid.uuid5(uuid.NAMESPACE_DNS, f"hw5:{def_act}"))

    conn = _get_conn()
    try:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute("CREATE SCHEMA IF NOT EXISTS hw4;")
            cur.execute("CREATE SCHEMA IF NOT EXISTS hw5;")
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS hw4.active_model (
                    id BIGSERIAL PRIMARY KEY,
                    model_name TEXT NOT NULL,
                    model_version TEXT NOT NULL,
                    activation_id TEXT NOT NULL UNIQUE,
                    state_id TEXT NOT NULL,
                    activated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                );
                """
            )
            cur.execute("SELECT COUNT(*) FROM hw4.active_model;")
            if cur.fetchone()[0] == 0:
                cur.execute(
                    """
                    INSERT INTO hw4.active_model (model_name, model_version, activation_id, state_id)
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (activation_id) DO NOTHING;
                    """,
                    (def_name, def_ver, def_act, def_state),
                )
    finally:
        conn.close()


def _get_active_model() -> dict[str, str] | None:
    try:
        conn = _get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT model_name, model_version, activation_id, state_id
                    FROM hw4.active_model
                    ORDER BY id DESC
                    LIMIT 1;
                    """
                )
                row = cur.fetchone()
                if not row:
                    return None
                return {
                    "model_name": str(row[0]),
                    "model_version": str(row[1]),
                    "activation_id": str(row[2]),
                    "state_id": str(row[3]),
                }
        finally:
            conn.close()
    except Exception:
        return None


@asynccontextmanager
async def lifespan(app: FastAPI):
    _init_db()
    yield


app = FastAPI(title="hw5-gateway", lifespan=lifespan)


@app.get("/health")
async def health():
    try:
        conn = _get_conn()
        conn.close()
    except Exception as exc:
        return _err(503, "not_ready", f"Postgres unavailable: {exc}")

    try:
        async with httpx.AsyncClient(timeout=5.0) as client:
            f_resp = await client.get(f"{FEATURE_SERVICE_URL}/health")
            m_resp = await client.get(f"{MODEL_SERVICE_URL}/health")
        if f_resp.status_code != 200 or m_resp.status_code != 200:
            return _err(503, "not_ready", "Downstream services are not ready")
    except Exception as exc:
        return _err(503, "not_ready", f"Downstream check failed: {exc}")

    active = _get_active_model()
    if active is None:
        return _err(503, "not_ready", "Active model state is not initialized")
    return {
        "status": "ok",
        "model_name": active["model_name"],
        "model_version": active["model_version"],
    }


@app.get("/model")
async def get_model():
    active = _get_active_model()
    if active is None:
        return _err(503, "not_ready", "Active model is not configured")
    return active


@app.post("/admin/activate")
async def activate_model(request: Request):
    try:
        payload = await request.json()
    except Exception:
        return _err(400, "invalid_request", "Malformed JSON body")

    if not isinstance(payload, dict):
        return _err(400, "invalid_request", "Request body must be a JSON object")

    model_name = payload.get("model_name")
    model_version = payload.get("model_version")
    activation_id = payload.get("activation_id")

    if not isinstance(model_name, str) or not model_name.strip():
        return _err(400, "invalid_request", "model_name must be a non-empty string")
    if isinstance(model_version, bool) or not isinstance(model_version, (str, int)) or not str(model_version).strip():
        return _err(400, "invalid_request", "model_version must be a non-empty string or int")
    if not isinstance(activation_id, str) or not activation_id.strip():
        return _err(400, "invalid_request", "activation_id must be a non-empty string")

    m_name = model_name.strip()
    m_ver = str(model_version).strip()
    act_id = activation_id.strip()

    if m_name not in ALLOWED_MODELS:
        return _err(404, "model_not_found", f"Model {m_name} is not allowed")

    try:
        conn = _get_conn()
        try:
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT model_name, model_version, activation_id, state_id
                    FROM hw4.active_model
                    WHERE activation_id = %s;
                    """,
                    (act_id,),
                )
                existing = cur.fetchone()
                if existing:
                    if str(existing[0]) != m_name or str(existing[1]) != m_ver:
                        return _err(400, "invalid_request", "activation_id already used with different model/version")
                    return {
                        "model_name": str(existing[0]),
                        "model_version": str(existing[1]),
                        "activation_id": str(existing[2]),
                        "state_id": str(existing[3]),
                    }
        finally:
            conn.close()
    except Exception as exc:
        return _err(503, "not_ready", f"Postgres error: {exc}")

    dummy_features = {
        "order_count_90d": 0,
        "total_amount_90d": "0.000000",
        "average_order_amount_90d": "0.00",
        "days_since_last_order": -1,
        "distinct_stock_codes_90d": 0,
        "return_rate_90d": "0.000000",
        "order_count_30d": 0,
        "total_amount_30d": "0.000000",
    }
    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            probe = await client.post(
                f"{MODEL_SERVICE_URL}/predict",
                json={"model_name": m_name, "model_version": m_ver, "features": dummy_features},
            )
    except Exception as exc:
        return _err(503, "model_unavailable", f"model-service unreachable: {exc}")

    if probe.status_code != 200:
        try:
            err_body = probe.json()
            if isinstance(err_body, dict) and "error" in err_body:
                return JSONResponse(status_code=probe.status_code, content=err_body)
        except Exception:
            pass
        return _err(probe.status_code, "model_unavailable", "Failed to validate model version")

    new_state_id = str(uuid.uuid4())
    try:
        conn = _get_conn()
        try:
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO hw4.active_model (model_name, model_version, activation_id, state_id)
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (activation_id) DO NOTHING;
                    """,
                    (m_name, m_ver, act_id, new_state_id),
                )
                cur.execute(
                    """
                    SELECT model_name, model_version, activation_id, state_id
                    FROM hw4.active_model
                    WHERE activation_id = %s;
                    """,
                    (act_id,),
                )
                row = cur.fetchone()
                return {
                    "model_name": str(row[0]),
                    "model_version": str(row[1]),
                    "activation_id": str(row[2]),
                    "state_id": str(row[3]),
                }
        finally:
            conn.close()
    except Exception as exc:
        return _err(503, "not_ready", f"Failed to persist active model: {exc}")


async def _predict_single(
    client: httpx.AsyncClient,
    client_id: str,
    as_of_date: str,
    active: dict[str, str],
) -> dict[str, Any] | JSONResponse:
    try:
        f_resp = await client.get(
            f"{FEATURE_SERVICE_URL}/features",
            params={"client_id": client_id, "as_of": as_of_date},
        )
    except Exception as exc:
        return _err(503, "features_unavailable", f"feature-service unreachable: {exc}")

    if f_resp.status_code != 200:
        try:
            err_body = f_resp.json()
            if isinstance(err_body, dict) and "error" in err_body:
                return JSONResponse(status_code=f_resp.status_code, content=err_body)
        except Exception:
            pass
        return _err(503, "features_unavailable", f"feature-service error HTTP {f_resp.status_code}")

    f_data = f_resp.json()
    features = f_data["features"]

    try:
        m_resp = await client.post(
            f"{MODEL_SERVICE_URL}/predict",
            json={
                "model_name": active["model_name"],
                "model_version": active["model_version"],
                "features": features,
            },
        )
    except Exception as exc:
        return _err(503, "model_unavailable", f"model-service unreachable: {exc}")

    if m_resp.status_code != 200:
        try:
            err_body = m_resp.json()
            if isinstance(err_body, dict) and "error" in err_body:
                return JSONResponse(status_code=m_resp.status_code, content=err_body)
        except Exception:
            pass
        return _err(503, "model_unavailable", f"model-service error HTTP {m_resp.status_code}")

    m_data = m_resp.json()
    return {
        "client_id": client_id,
        "as_of": as_of_date,
        "probability": float(m_data["probability"]),
        "model_name": active["model_name"],
        "model_version": active["model_version"],
        "feature_key": f"hw4:features:{client_id}:{as_of_date}",
    }


@app.post("/predict")
async def predict(request: Request):
    try:
        payload = await request.json()
    except Exception:
        return _err(400, "invalid_request", "Malformed JSON body")

    if not isinstance(payload, dict):
        return _err(400, "invalid_request", "Request body must be a JSON object")

    client_id = payload.get("client_id")
    as_of_raw = payload.get("as_of")

    if not isinstance(client_id, str) or not client_id.strip():
        return _err(400, "invalid_request", "client_id must be a non-empty string")
    as_of_date = _normalize_date(as_of_raw)
    if as_of_date is None:
        return _err(400, "invalid_request", "as_of must be a valid YYYY-MM-DD date")

    active = _get_active_model()
    if active is None:
        return _err(503, "not_ready", "Active model is not ready")

    async with httpx.AsyncClient(timeout=15.0) as client:
        res = await _predict_single(client, client_id.strip(), as_of_date, active)
    return res


@app.post("/predict/batch")
async def predict_batch(request: Request):
    try:
        payload = await request.json()
    except Exception:
        return _err(400, "invalid_request", "Malformed JSON body")

    if not isinstance(payload, dict):
        return _err(400, "invalid_request", "Request body must be a JSON object")

    items = payload.get("items")
    if not isinstance(items, list):
        return _err(400, "invalid_request", "items must be a list")

    parsed_items: list[tuple[str, str]] = []
    for idx, item in enumerate(items):
        if not isinstance(item, dict):
            return _err(400, "invalid_request", f"Item at index {idx} must be an object")
        cid = item.get("client_id")
        as_of_raw = item.get("as_of")
        if not isinstance(cid, str) or not cid.strip():
            return _err(400, "invalid_request", f"Invalid client_id at index {idx}")
        as_of_date = _normalize_date(as_of_raw)
        if as_of_date is None:
            return _err(400, "invalid_request", f"Invalid as_of at index {idx}")
        parsed_items.append((cid.strip(), as_of_date))

    active = _get_active_model()
    if active is None:
        return _err(503, "not_ready", "Active model is not ready")

    results: list[dict[str, Any]] = []
    async with httpx.AsyncClient(timeout=15.0) as client:
        for cid, as_of_date in parsed_items:
            res = await _predict_single(client, cid, as_of_date, active)
            if isinstance(res, JSONResponse):
                return res
            results.append(res)

    return {"results": results}


@app.get("/predictions/{request_id}")
async def get_prediction(request_id: str):
    try:
        conn = _get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT request_id, client_id, as_of, status, features_json,
                           model_name, model_version, probability, educational_now, created_at
                    FROM hw5.predictions
                    WHERE request_id = %s;
                    """,
                    (request_id,),
                )
                row = cur.fetchone()
                if row:
                    created = row[9]
                    if isinstance(created, datetime):
                        created_str = created.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                    else:
                        created_str = str(created)
                    return {
                        "request_id": str(row[0]),
                        "client_id": str(row[1]),
                        "as_of": row[2].isoformat() if hasattr(row[2], "isoformat") else str(row[2]),
                        "status": str(row[3]),
                        "features": json.loads(row[4]) if row[4] is not None else None,
                        "model_name": str(row[5]) if row[5] is not None else None,
                        "model_version": str(row[6]) if row[6] is not None else None,
                        "probability": float(row[7]) if row[7] is not None else None,
                        "educational_now": row[8].isoformat() if hasattr(row[8], "isoformat") else str(row[8]),
                        "created_at": created_str,
                    }

                cur.execute(
                    "SELECT 1 FROM hw5.request_choices WHERE request_id = %s;",
                    (request_id,),
                )
                if cur.fetchone():
                    return {"request_id": request_id, "status": "pending"}
        finally:
            conn.close()
    except Exception as exc:
        return _err(503, "not_ready", f"Postgres error: {exc}")

    return _err(404, "prediction_not_found", f"Prediction {request_id} not found")
