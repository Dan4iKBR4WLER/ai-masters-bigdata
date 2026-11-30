from __future__ import annotations

import hashlib
import json
import os
import tempfile
from pathlib import Path
from typing import Any

import mlflow
from mlflow.tracking import MlflowClient

from common import (
    BUCKET_NAME,
    CONTRACT_VERSION,
    MLFLOW_URI,
    S3_ACCESS_KEY,
    S3_ENDPOINT,
    S3_SECRET_KEY,
    StageError,
    ensure_bucket,
    get_s3_client,
    pretty_json_bytes,
    put_s3_bytes,
    record_stage_error,
    sha256_bytes,
)


def run_publish(**kwargs) -> dict[str, Any]:
    os.environ["MLFLOW_TRACKING_URI"] = MLFLOW_URI
    os.environ["MLFLOW_S3_ENDPOINT_URL"] = S3_ENDPOINT
    os.environ["AWS_ACCESS_KEY_ID"] = S3_ACCESS_KEY
    os.environ["AWS_SECRET_ACCESS_KEY"] = S3_SECRET_KEY
    os.environ["AWS_DEFAULT_REGION"] = "us-east-1"

    dag_run = kwargs.get("dag_run")
    execution_id = (dag_run.run_id if dag_run else None) or os.environ.get("HW3_EXECUTION_ID", "")
    s3 = get_s3_client()
    ensure_bucket(s3)

    try:
        run_prefix = f"runs/{execution_id}/"
        req_bytes = s3.get_object(Bucket=BUCKET_NAME, Key=f"{run_prefix}input/request.json")["Body"].read()
        exp_bytes = s3.get_object(Bucket=BUCKET_NAME, Key=f"{run_prefix}selection/experiments.json")["Body"].read()
        sel_bytes = s3.get_object(Bucket=BUCKET_NAME, Key=f"{run_prefix}selection/selected.json")["Body"].read()
        val_met_bytes = s3.get_object(Bucket=BUCKET_NAME, Key=f"{run_prefix}selection/validation_metrics.json")[
            "Body"
        ].read()
        test_met_bytes = s3.get_object(Bucket=BUCKET_NAME, Key=f"{run_prefix}evaluation/test_metrics.json")[
            "Body"
        ].read()
        test_pred_bytes = s3.get_object(Bucket=BUCKET_NAME, Key=f"{run_prefix}evaluation/test_predictions.parquet")[
            "Body"
        ].read()

        request = json.loads(req_bytes.decode("utf-8"))
        selected = json.loads(sel_bytes.decode("utf-8"))
        test_metrics = json.loads(test_met_bytes.decode("utf-8"))

        submission_sha = request["submission_sha"]
        input_sha256 = request["input_sha256"]
        model_id = selected["model_id"]

        mlflow.set_tracking_uri(MLFLOW_URI)
        client = MlflowClient(tracking_uri=MLFLOW_URI)
        exp = client.get_experiment_by_name("hw3")
        if exp is None:
            raise StageError("INVALID_REQUEST", "MLflow experiment hw3 not found")

        parents = client.search_runs(
            [exp.experiment_id],
            filter_string=(
                f"tags.run_kind = 'parent' and tags.execution_id = '{execution_id}' "
                f"and tags.submission_sha = '{submission_sha}'"
            ),
        )
        if not parents:
            raise StageError("INVALID_REQUEST", "Parent MLflow run not found")
        parent_run_id = parents[0].info.run_id

        with mlflow.start_run(run_id=parent_run_id, experiment_id=exp.experiment_id):
            mlflow.set_tags(
                {
                    "contract_version": CONTRACT_VERSION,
                    "execution_id": execution_id,
                    "submission_sha": submission_sha,
                    "dataset_version": request["dataset_version"],
                    "input_sha256": input_sha256,
                    "selected_experiment_id": selected["experiment_id"],
                    "model_id": model_id,
                    "status": "ready",
                }
            )
            for rec in test_metrics.get("records", []):
                role = rec["role"]
                group = rec["group"]
                if rec.get("log_loss") is not None:
                    mlflow.log_metric(f"test.{role}.{group}.log_loss", float(rec["log_loss"]))
                if rec.get("roc_auc") is not None:
                    mlflow.log_metric(f"test.{role}.{group}.roc_auc", float(rec["roc_auc"]))

            with tempfile.TemporaryDirectory() as tmpdir:
                tmp = Path(tmpdir)
                artifacts_to_log = {
                    "request.json": req_bytes,
                    "experiments.json": exp_bytes,
                    "selected.json": sel_bytes,
                    "validation_metrics.json": val_met_bytes,
                    "test_metrics.json": test_met_bytes,
                    "test_predictions.parquet": test_pred_bytes,
                }
                for fname, raw_data in artifacts_to_log.items():
                    f_path = tmp / fname
                    f_path.write_bytes(raw_data)
                    mlflow.log_artifact(str(f_path))

        paginator = s3.get_paginator("list_objects_v2")
        file_entries: list[dict[str, str]] = []
        for page in paginator.paginate(Bucket=BUCKET_NAME, Prefix=run_prefix):
            for obj in page.get("Contents", []):
                key = obj["Key"]
                rel = key[len(run_prefix) :]
                if not rel or rel == "result.json" or rel.startswith("errors/"):
                    continue
                body = s3.get_object(Bucket=BUCKET_NAME, Key=key)["Body"].read()
                file_entries.append({"path": rel, "sha256": sha256_bytes(body)})

        file_entries.sort(key=lambda x: x["path"])

        result_obj = {
            "contract_version": CONTRACT_VERSION,
            "execution_id": execution_id,
            "submission_sha": submission_sha,
            "input_sha256": input_sha256,
            "model_id": model_id,
            "parent_mlflow_run_id": parent_run_id,
            "status": "ready",
            "files": file_entries,
        }
        result_bytes = pretty_json_bytes(result_obj)
        result_sha = put_s3_bytes(s3, f"{run_prefix}result.json", result_bytes, "application/json")

        current_obj = {
            "execution_id": execution_id,
            "result_uri": f"s3://{BUCKET_NAME}/{run_prefix}result.json",
            "sha256": result_sha,
        }
        put_s3_bytes(s3, "current.json", pretty_json_bytes(current_obj), "application/json")

        return {"status": "ready", "execution_id": execution_id, "result_sha256": result_sha}
    except StageError as exc:
        record_stage_error(s3, execution_id, "publish", exc.error_code, exc.message)
        raise
    except Exception as exc:
        record_stage_error(s3, execution_id, "publish", "INVALID_REQUEST", str(exc))
        raise
