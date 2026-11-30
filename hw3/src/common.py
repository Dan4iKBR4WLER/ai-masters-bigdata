from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
from typing import Any

import boto3
from botocore.client import Config

CONTRACT_VERSION = "hw3-temporal-v1"
BUCKET_NAME = "hw3"
S3_ENDPOINT = os.environ.get("MLFLOW_S3_ENDPOINT_URL", "http://seaweedfs:8333")
S3_ACCESS_KEY = os.environ.get("AWS_ACCESS_KEY_ID", "local-hw3")
S3_SECRET_KEY = os.environ.get("AWS_SECRET_ACCESS_KEY", "local-hw3-only")
MLFLOW_URI = os.environ.get("MLFLOW_TRACKING_URI", "http://mlflow:5000")

FEATURES = ("order_count", "total_amount", "average_order_amount")
EPSILON = 1e-12


class StageError(RuntimeError):
    def __init__(self, error_code: str, message: str):
        self.error_code = error_code
        self.message = message
        super().__init__(f"{error_code}: {message}")


def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT,
        aws_access_key_id=S3_ACCESS_KEY,
        aws_secret_access_key=S3_SECRET_KEY,
        region_name="us-east-1",
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


def ensure_bucket(s3=None) -> None:
    s3 = s3 or get_s3_client()
    try:
        s3.head_bucket(Bucket=BUCKET_NAME)
    except Exception:
        try:
            s3.create_bucket(Bucket=BUCKET_NAME)
        except Exception:
            pass


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def canonical_json_bytes(obj: Any) -> bytes:
    return json.dumps(obj, ensure_ascii=True, sort_keys=True, separators=(",", ":")).encode("utf-8")


def pretty_json_bytes(obj: Any) -> bytes:
    return (json.dumps(obj, ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode("utf-8")


def put_s3_bytes(s3, key: str, data: bytes, content_type: str = "application/octet-stream") -> str:
    s3.put_object(Bucket=BUCKET_NAME, Key=key, Body=data, ContentType=content_type)
    return sha256_bytes(data)


def put_s3_file(s3, key: str, path: Path) -> str:
    s3.upload_file(str(path), BUCKET_NAME, key)
    return sha256_file(path)


def delete_s3_prefix(s3, prefix: str) -> None:
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=BUCKET_NAME, Prefix=prefix):
        contents = page.get("Contents", [])
        if contents:
            s3.delete_objects(
                Bucket=BUCKET_NAME,
                Delete={"Objects": [{"Key": obj["Key"]} for obj in contents]},
            )


def record_stage_error(s3, execution_id: str | None, stage: str, error_code: str, message: str) -> None:
    if not execution_id:
        return
    try:
        ensure_bucket(s3)
        payload = {
            "contract_version": CONTRACT_VERSION,
            "execution_id": execution_id,
            "stage": stage,
            "status": "FAILED",
            "error_code": error_code,
            "message": message,
        }
        put_s3_bytes(s3, f"runs/{execution_id}/errors/{stage}.json", pretty_json_bytes(payload), "application/json")
    except Exception:
        pass
