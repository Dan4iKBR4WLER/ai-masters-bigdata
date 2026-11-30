from __future__ import annotations

import json
import os
import re
from pathlib import Path
from typing import Any

from common import (
    CONTRACT_VERSION,
    StageError,
    canonical_json_bytes,
    delete_s3_prefix,
    ensure_bucket,
    get_s3_client,
    put_s3_bytes,
    put_s3_file,
    record_stage_error,
    sha256_file,
)

INPUT_ROOT = Path("/input").resolve()
EXECUTION_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")


def _load_strict_json(path: Path) -> dict[str, Any]:
    def pairs(items):
        res = {}
        for k, v in items:
            if k in res:
                raise StageError("INVALID_REQUEST", f"Duplicate key: {k}")
            res[k] = v
        return res

    try:
        data = json.loads(
            path.read_text(encoding="utf-8"),
            object_pairs_hook=pairs,
            parse_constant=lambda _: (_ for _ in ()).throw(ValueError("nonfinite")),
        )
    except StageError:
        raise
    except Exception as exc:
        raise StageError("INVALID_REQUEST", f"Malformed JSON in {path.name}") from exc
    if not isinstance(data, dict):
        raise StageError("INVALID_REQUEST", "Request must be a JSON object")
    return data


def _resolve_input_file(rel_or_abs: str) -> Path:
    if not isinstance(rel_or_abs, str) or not rel_or_abs:
        raise StageError("INVALID_REQUEST", "Empty path in request")
    p = Path(rel_or_abs)
    candidate = p if p.is_absolute() else (INPUT_ROOT / p)
    try:
        resolved = candidate.resolve(strict=True)
        resolved.relative_to(INPUT_ROOT)
    except Exception as exc:
        raise StageError("INVALID_REQUEST", f"Invalid or out-of-bounds path: {rel_or_abs}") from exc
    if not resolved.is_file():
        raise StageError("INVALID_REQUEST", f"File not found: {rel_or_abs}")
    return resolved


def run_stage_input(**kwargs) -> dict[str, Any]:
    dag_run = kwargs.get("dag_run")
    conf = (dag_run.conf if dag_run else None) or {}
    dag_run_id = dag_run.run_id if dag_run else os.environ.get("HW3_EXECUTION_ID")

    s3 = get_s3_client()
    ensure_bucket(s3)
    execution_id = dag_run_id

    try:
        request_path_raw = conf.get("request_path") or "/input/request.json"
        request_path = _resolve_input_file(request_path_raw)
        request = _load_strict_json(request_path)

        req_exec_id = request.get("execution_id")
        if not isinstance(req_exec_id, str) or not EXECUTION_ID_RE.fullmatch(req_exec_id):
            raise StageError("INVALID_REQUEST", "Invalid execution_id")
        if dag_run_id and req_exec_id != dag_run_id:
            raise StageError("INVALID_REQUEST", f"dag_run_id ({dag_run_id}) != execution_id ({req_exec_id})")
        execution_id = req_exec_id

        if request.get("contract_version") != CONTRACT_VERSION:
            raise StageError("INVALID_REQUEST", "Unsupported contract_version")
        if request.get("history_days") != 90 or request.get("horizon_days") != 30:
            raise StageError("INVALID_REQUEST", "history_days must be 90 and horizon_days must be 30")

        for field in ("submission_sha", "dataset_version", "input_path", "input_sha256", "observed_from", "observed_until"):
            if not isinstance(request.get(field), str) or not request[field]:
                raise StageError("INVALID_REQUEST", f"Missing or invalid field: {field}")

        snapshots = request.get("snapshots")
        if not isinstance(snapshots, list) or not snapshots:
            raise StageError("INVALID_REQUEST", "snapshots must be a non-empty list")
        splits = [s.get("split") for s in snapshots if isinstance(s, dict)]
        if len(splits) != len(snapshots) or any(sp not in {"train", "validation", "test"} for sp in splits):
            raise StageError("INVALID_REQUEST", "Invalid snapshot split")
        if len(set(splits)) != len(splits):
            raise StageError("INVALID_REQUEST", "Duplicate snapshot splits")

        csv_path = _resolve_input_file(request["input_path"])
        actual_sha = sha256_file(csv_path)
        if actual_sha != request["input_sha256"]:
            raise StageError("INPUT_HASH_MISMATCH", f"Expected {request['input_sha256']}, got {actual_sha}")

        prefix = f"runs/{execution_id}/input/"
        delete_s3_prefix(s3, prefix)
        put_s3_file(s3, f"{prefix}input.csv.gz", csv_path)
        put_s3_bytes(s3, f"{prefix}request.json", canonical_json_bytes(request), "application/json")

        return {
            "execution_id": execution_id,
            "submission_sha": request["submission_sha"],
            "dataset_version": request["dataset_version"],
            "input_sha256": request["input_sha256"],
        }
    except StageError as exc:
        record_stage_error(s3, execution_id, "stage_input", exc.error_code, exc.message)
        raise
    except Exception as exc:
        record_stage_error(s3, execution_id, "stage_input", "INVALID_REQUEST", str(exc))
        raise
