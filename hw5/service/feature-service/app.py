from __future__ import annotations

import json
import os
from datetime import datetime

import redis
from fastapi import FastAPI, Query
from fastapi.responses import JSONResponse

REDIS_URL = os.environ.get("REDIS_URL", "redis://redis:6379/0")

FEATURE_NAMES = (
    "order_count_90d",
    "total_amount_90d",
    "average_order_amount_90d",
    "days_since_last_order",
    "distinct_stock_codes_90d",
    "return_rate_90d",
    "order_count_30d",
    "total_amount_30d",
)

app = FastAPI(title="hw4-feature-service")
redis_client = redis.Redis.from_url(REDIS_URL, decode_responses=True, socket_timeout=3, socket_connect_timeout=3)


def _err(status_code: int, code: str, message: str) -> JSONResponse:
    return JSONResponse(status_code=status_code, content={"error": {"code": code, "message": message}})


def _normalize_date(as_of: str) -> str | None:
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


@app.get("/health")
def health():
    try:
        redis_client.ping()
        return {"status": "ok"}
    except Exception as exc:
        return _err(503, "features_unavailable", f"Redis unavailable: {exc}")


@app.get("/features")
def get_features(
    client_id: str | None = Query(default=None),
    as_of: str | None = Query(default=None),
):
    if not client_id or not client_id.strip() or not as_of:
        return _err(400, "invalid_request", "client_id and as_of are required")

    cid = client_id.strip()
    norm_date = _normalize_date(as_of)
    if norm_date is None:
        return _err(400, "invalid_request", "as_of must be YYYY-MM-DD or YYYY-MM-DDTHH:MM:SS")

    try:
        exists_client = redis_client.sismember("hw4:clients", cid)
        if not exists_client:
            return _err(404, "client_not_found", f"Client {cid} not found in history")

        raw = redis_client.get(f"hw4:features:{cid}:{norm_date}")
        if raw is None and as_of.strip() != norm_date:
            raw = redis_client.get(f"hw4:features:{cid}:{as_of.strip()}")
    except Exception as exc:
        return _err(503, "features_unavailable", f"Redis error: {exc}")

    if raw is None:
        return _err(404, "feature_not_found", f"No features for {cid} at {norm_date}")

    data = json.loads(raw)
    features = {k: data[k] for k in FEATURE_NAMES if k in data}
    return {
        "client_id": cid,
        "as_of": norm_date,
        "features": features,
    }
