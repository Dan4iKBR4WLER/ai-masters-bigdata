from __future__ import annotations

import json
import os
import tempfile
from decimal import Decimal
from pathlib import Path

import boto3
import pyarrow.parquet as pq
import redis
from botocore.client import Config

S3_ENDPOINT = os.environ.get("MLFLOW_S3_ENDPOINT_URL", "http://seaweedfs:8333")
S3_ACCESS_KEY = os.environ.get("AWS_ACCESS_KEY_ID", "local-hw4")
S3_SECRET_KEY = os.environ.get("AWS_SECRET_ACCESS_KEY", "local-hw4-only")
BUCKET_NAME = os.environ.get("HW4_BUCKET", "hw4")
REDIS_URL = os.environ.get("REDIS_URL", "redis://redis:6379/0")


def _s3():
    return boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT,
        aws_access_key_id=S3_ACCESS_KEY,
        aws_secret_access_key=S3_SECRET_KEY,
        region_name="us-east-1",
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


def _fmt_dec(val, scale: int) -> str:
    if isinstance(val, Decimal):
        return f"{val:.{scale}f}"
    return f"{Decimal(str(val)):.{scale}f}"


def main() -> None:
    s3 = _s3()
    r = redis.Redis.from_url(REDIS_URL, decode_responses=True)
    r.ping()

    with tempfile.TemporaryDirectory() as tmpdir:
        local_parquet = Path(tmpdir) / "features.parquet"
        s3.download_file(BUCKET_NAME, "offline/features/features.parquet", str(local_parquet))
        rows = pq.read_table(local_parquet).to_pylist()

    pipe = r.pipeline()
    clients: set[str] = set()
    loaded = 0

    for row in rows:
        client_id = str(row["client_id"])
        as_of_full = str(row["as_of"])
        as_of_date = as_of_full[:10]
        clients.add(client_id)

        payload = {
            "client_id": client_id,
            "as_of": as_of_full,
            "order_count_90d": int(row["order_count_90d"]),
            "total_amount_90d": _fmt_dec(row["total_amount_90d"], 6),
            "average_order_amount_90d": _fmt_dec(row["average_order_amount_90d"], 2),
            "days_since_last_order": int(row["days_since_last_order"]),
            "distinct_stock_codes_90d": int(row["distinct_stock_codes_90d"]),
            "return_rate_90d": _fmt_dec(row["return_rate_90d"], 6),
            "order_count_30d": int(row["order_count_30d"]),
            "total_amount_30d": _fmt_dec(row["total_amount_30d"], 6),
        }
        encoded = json.dumps(payload, ensure_ascii=False)
        pipe.set(f"hw4:features:{client_id}:{as_of_full}", encoded)
        if as_of_date != as_of_full:
            pipe.set(f"hw4:features:{client_id}:{as_of_date}", encoded)
        loaded += 1

    if clients:
        pipe.sadd("hw4:clients", *clients)
    pipe.execute()
    print(f"Loaded {loaded} feature records for {len(clients)} clients into Redis.")


if __name__ == "__main__":
    main()
