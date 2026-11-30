from __future__ import annotations

import os

os.environ["OMP_NUM_THREADS"] = "1"
os.environ["OPENBLAS_NUM_THREADS"] = "1"
os.environ["MKL_NUM_THREADS"] = "1"
os.environ["NUMEXPR_NUM_THREADS"] = "1"

import json
import random
import shutil
import tempfile
from pathlib import Path
from typing import Any

import joblib
import mlflow
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from mlflow.tracking import MlflowClient

from common import (
    BUCKET_NAME,
    CONTRACT_VERSION,
    EPSILON,
    FEATURES,
    MLFLOW_URI,
    S3_ACCESS_KEY,
    S3_ENDPOINT,
    S3_SECRET_KEY,
    StageError,
    canonical_json_bytes,
    delete_s3_prefix,
    ensure_bucket,
    get_s3_client,
    pretty_json_bytes,
    put_s3_bytes,
    put_s3_file,
    record_stage_error,
    sha256_bytes,
    sha256_file,
)
from modeling import build_metric_record, build_pipeline, extract_resolved_params

CANDIDATES_PATH = Path("/opt/airflow/config/candidates.json")
LOCK_PATH = Path("/opt/airflow/requirements.lock")

PRED_SCHEMA = pa.schema(
    [
        ("experiment_id", pa.string()),
        ("customer_id", pa.string()),
        ("as_of", pa.string()),
        ("split", pa.string()),
        ("label", pa.int64()),
        ("probability", pa.float64()),
        ("in_slice", pa.bool_()),
    ]
)


def _read_s3_parquet(s3, prefix: str) -> pd.DataFrame:
    paginator = s3.get_paginator("list_objects_v2")
    keys = []
    for page in paginator.paginate(Bucket=BUCKET_NAME, Prefix=prefix):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".parquet"):
                keys.append(obj["Key"])
    if not keys:
        return pd.DataFrame(
            columns=["customer_id", "as_of", "order_count", "total_amount", "average_order_amount", "label", "split"]
        )
    tables = []
    with tempfile.TemporaryDirectory() as tmpdir:
        for idx, key in enumerate(sorted(keys)):
            local_p = Path(tmpdir) / f"part_{idx}.parquet"
            s3.download_file(BUCKET_NAME, key, str(local_p))
            tables.append(pq.read_table(local_p))
    return pa.concat_tables(tables).to_pandas()


def _prepare_features(df: pd.DataFrame) -> pd.DataFrame:
    out = pd.DataFrame(index=df.index)
    out["order_count"] = df["order_count"].astype("float64")
    out["total_amount"] = df["total_amount"].apply(lambda x: float(x)).astype("float64")
    out["average_order_amount"] = df["average_order_amount"].apply(lambda x: float(x)).astype("float64")
    return out[list(FEATURES)]


def _predict_pos_proba(pipeline, X: pd.DataFrame) -> np.ndarray:
    probs = pipeline.predict_proba(X)
    est = pipeline.steps[-1][1]
    classes = list(est.classes_)
    if 1 in classes:
        idx = classes.index(1)
        p = probs[:, idx]
    else:
        p = np.zeros(len(X), dtype=np.float64)
    return np.asarray(p, dtype=np.float64)


def run_train_select(**kwargs) -> dict[str, Any]:
    random.seed(2026)
    np.random.seed(2026)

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
        req_obj = s3.get_object(Bucket=BUCKET_NAME, Key=f"runs/{execution_id}/input/request.json")
        request = json.loads(req_obj["Body"].read().decode("utf-8"))
        submission_sha = request["submission_sha"]
        dataset_version = request["dataset_version"]
        input_sha256 = request["input_sha256"]

        train_df = _read_s3_parquet(s3, f"runs/{execution_id}/examples/train/")
        val_df = _read_s3_parquet(s3, f"runs/{execution_id}/examples/validation/")

        if len(train_df) == 0:
            raise StageError("EMPTY_TRAIN", "Training split is empty")
        train_classes = set(train_df["label"].astype(int).tolist())
        if len(train_classes) < 2:
            raise StageError("TRAIN_SINGLE_CLASS", "Training split has fewer than 2 classes")
        if len(val_df) == 0:
            raise StageError("EMPTY_VALIDATION", "Validation split is empty")

        train_df = train_df.sort_values(["as_of", "customer_id"], kind="mergesort").reset_index(drop=True)
        val_df = val_df.sort_values(["as_of", "customer_id"], kind="mergesort").reset_index(drop=True)

        X_train = _prepare_features(train_df)
        y_train = train_df["label"].astype("int64").to_numpy()
        X_val = _prepare_features(val_df)
        y_val = val_df["label"].astype("int64").tolist()
        val_in_slice = (val_df["order_count"].astype("int64") == 1).tolist()

        p_train = float(np.mean(y_train))

        candidates = json.loads(CANDIDATES_PATH.read_text(encoding="utf-8"))

        mlflow.set_tracking_uri(MLFLOW_URI)
        client = MlflowClient(tracking_uri=MLFLOW_URI)
        exp = client.get_experiment_by_name("hw3")
        if exp is None:
            exp_id = client.create_experiment("hw3")
        else:
            exp_id = exp.experiment_id

        parent_runs = client.search_runs(
            [exp_id],
            filter_string=(
                f"tags.run_kind = 'parent' and tags.execution_id = '{execution_id}' "
                f"and tags.submission_sha = '{submission_sha}'"
            ),
        )
        parent_run_id = parent_runs[0].info.run_id if parent_runs else None

        base_tags = {
            "contract_version": CONTRACT_VERSION,
            "execution_id": execution_id,
            "submission_sha": submission_sha,
            "dataset_version": dataset_version,
            "input_sha256": input_sha256,
            "seed": "2026",
        }

        all_val_pred_rows: list[dict[str, Any]] = []
        val_metric_records: list[dict[str, Any]] = []
        experiment_entries: list[dict[str, Any]] = []
        fitted_pipelines: dict[str, Any] = {}
        val_scores: dict[str, float] = {}

        with mlflow.start_run(run_id=parent_run_id, experiment_id=exp_id, run_name=execution_id) as parent_run:
            parent_run_id = parent_run.info.run_id
            mlflow.set_tags({**base_tags, "run_kind": "parent"})
            mlflow.log_params(
                {
                    "history_days": str(request["history_days"]),
                    "horizon_days": str(request["horizon_days"]),
                    "observed_from": request["observed_from"],
                    "observed_until": request["observed_until"],
                    "seed": "2026",
                }
            )

            existing_children = client.search_runs(
                [exp_id],
                filter_string=f"tags.mlflow.parentRunId = '{parent_run_id}'",
            )
            child_by_exp_id = {
                r.data.tags.get("experiment_id"): r.info.run_id
                for r in existing_children
                if r.data.tags.get("experiment_id")
            }

            for cfg in candidates:
                cand_id = cfg["experiment_id"]
                family = cfg["family"]
                existing_child_id = child_by_exp_id.get(cand_id)

                random.seed(2026)
                np.random.seed(2026)

                pipe = build_pipeline(cfg)
                pipe.fit(X_train, y_train)
                resolved = extract_resolved_params(pipe)
                fitted_pipelines[cand_id] = pipe

                probs = _predict_pos_proba(pipe, X_val).tolist()
                cand_rows = []
                for idx in range(len(val_df)):
                    row_dict = {
                        "experiment_id": cand_id,
                        "customer_id": str(val_df.loc[idx, "customer_id"]),
                        "as_of": str(val_df.loc[idx, "as_of"]),
                        "split": "validation",
                        "label": int(y_val[idx]),
                        "probability": float(probs[idx]),
                        "in_slice": bool(val_in_slice[idx]),
                    }
                    cand_rows.append(row_dict)
                    all_val_pred_rows.append(row_dict)

                m_rec = build_metric_record(cand_id, "candidate", "validation", "all", y_val, probs)
                val_metric_records.append(m_rec)
                val_scores[cand_id] = float(m_rec["log_loss"])

                with mlflow.start_run(
                    run_id=existing_child_id,
                    experiment_id=exp_id,
                    run_name=f"{execution_id}:{cand_id}",
                    nested=True,
                ) as child_run:
                    child_run_id = child_run.info.run_id
                    mlflow.set_tags(
                        {
                            **base_tags,
                            "run_kind": "candidate",
                            "experiment_id": cand_id,
                            "family": family,
                            "mlflow.parentRunId": parent_run_id,
                        }
                    )
                    mlflow.log_params(
                        {
                            "experiment_id": cand_id,
                            "family": family,
                            "candidate_json": json.dumps(cfg, sort_keys=True),
                            "seed": "2026",
                        }
                    )
                    if m_rec["log_loss"] is not None:
                        mlflow.log_metric("validation.all.log_loss", float(m_rec["log_loss"]))
                    if m_rec["roc_auc"] is not None:
                        mlflow.log_metric("validation.all.roc_auc", float(m_rec["roc_auc"]))

                    with tempfile.TemporaryDirectory() as tmp_child:
                        tmp_p = Path(tmp_child)
                        cfg_p = tmp_p / "config.json"
                        cfg_p.write_bytes(pretty_json_bytes(cfg))

                        met_p = tmp_p / "validation_metrics.json"
                        met_p.write_bytes(pretty_json_bytes(m_rec))

                        pred_p = tmp_p / "validation_predictions.parquet"
                        pq.write_table(pa.Table.from_pylist(cand_rows, schema=PRED_SCHEMA), pred_p)

                        mlflow.log_artifact(str(cfg_p))
                        mlflow.log_artifact(str(met_p))
                        mlflow.log_artifact(str(pred_p))

                experiment_entries.append(
                    {
                        "experiment_id": cand_id,
                        "family": family,
                        "config": cfg,
                        "resolved_params": resolved,
                        "mlflow_run_id": child_run_id,
                        "status": "FINISHED",
                    }
                )

            family_rank = {"constant": 0, "logistic": 1, "tree": 2}
            best_loss = min(val_scores.values())
            eligible = [cid for cid, score in val_scores.items() if score <= best_loss + EPSILON]
            cand_by_id = {c["experiment_id"]: c for c in experiment_entries}
            selected_id = min(
                eligible,
                key=lambda cid: (family_rank.get(cand_by_id[cid]["family"], 99), cid),
            )
            selected_entry = cand_by_id[selected_id]
            selected_pipe = fitted_pipelines[selected_id]

            with tempfile.TemporaryDirectory() as tmp_bundle_dir:
                b_dir = Path(tmp_bundle_dir) / "bundle"
                b_dir.mkdir(parents=True, exist_ok=True)

                pipe_path = b_dir / "pipeline.joblib"
                joblib.dump(selected_pipe, pipe_path)

                lock_dst = b_dir / "requirements.lock"
                shutil.copyfile(LOCK_PATH, lock_dst)

                schema_obj = {
                    "schema_version": "hw3-features-v1",
                    "positive_class": 1,
                    "features": [
                        {"name": "order_count", "source_type": "int64", "model_type": "float64"},
                        {"name": "total_amount", "source_type": "decimal(20,6)", "model_type": "float64"},
                        {"name": "average_order_amount", "source_type": "decimal(20,2)", "model_type": "float64"},
                    ],
                }
                schema_path = b_dir / "schema.json"
                schema_path.write_bytes(pretty_json_bytes(schema_obj))

                hashed_files = sorted(
                    [
                        {"path": fname, "sha256": sha256_file(b_dir / fname)}
                        for fname in ("pipeline.joblib", "requirements.lock", "schema.json")
                    ],
                    key=lambda x: x["path"],
                )
                model_id = sha256_bytes(canonical_json_bytes(hashed_files))

                manifest_obj = {
                    "contract_version": CONTRACT_VERSION,
                    "model_id": model_id,
                    "family": selected_entry["family"],
                    "files": hashed_files,
                }
                manifest_path = b_dir / "manifest.json"
                manifest_path.write_bytes(pretty_json_bytes(manifest_obj))

                with mlflow.start_run(
                    run_id=selected_entry["mlflow_run_id"],
                    experiment_id=exp_id,
                    nested=True,
                ):
                    mlflow.log_artifacts(str(b_dir), artifact_path="bundle")

                experiments_payload = {
                    "contract_version": CONTRACT_VERSION,
                    "execution_id": execution_id,
                    "submission_sha": submission_sha,
                    "dataset_version": dataset_version,
                    "input_sha256": input_sha256,
                    "candidates": experiment_entries,
                }
                val_metrics_payload = {
                    "contract_version": CONTRACT_VERSION,
                    "execution_id": execution_id,
                    "records": val_metric_records,
                }
                selected_payload = {
                    "contract_version": CONTRACT_VERSION,
                    "execution_id": execution_id,
                    "submission_sha": submission_sha,
                    "dataset_version": dataset_version,
                    "input_sha256": input_sha256,
                    "experiment_id": selected_id,
                    "family": selected_entry["family"],
                    "mlflow_run_id": selected_entry["mlflow_run_id"],
                    "validation_log_loss": val_scores[selected_id],
                    "p_train": p_train,
                    "model_id": model_id,
                    "selection_rule": "validation_log_loss_v1",
                }

                sel_prefix = f"runs/{execution_id}/selection/"
                delete_s3_prefix(s3, sel_prefix)

                put_s3_bytes(s3, f"{sel_prefix}experiments.json", pretty_json_bytes(experiments_payload), "application/json")
                put_s3_bytes(
                    s3, f"{sel_prefix}validation_metrics.json", pretty_json_bytes(val_metrics_payload), "application/json"
                )
                put_s3_bytes(s3, f"{sel_prefix}selected.json", pretty_json_bytes(selected_payload), "application/json")

                val_pred_local = Path(tmp_bundle_dir) / "validation_predictions.parquet"
                pq.write_table(pa.Table.from_pylist(all_val_pred_rows, schema=PRED_SCHEMA), val_pred_local)
                put_s3_file(s3, f"{sel_prefix}validation_predictions.parquet", val_pred_local)

                for fname in ("manifest.json", "schema.json", "requirements.lock", "pipeline.joblib"):
                    put_s3_file(s3, f"{sel_prefix}bundle/{fname}", b_dir / fname)

        return {"parent_mlflow_run_id": parent_run_id, "selected_experiment_id": selected_id, "model_id": model_id}
    except StageError as exc:
        record_stage_error(s3, execution_id, "train_select", exc.error_code, exc.message)
        raise
    except Exception as exc:
        record_stage_error(s3, execution_id, "train_select", "INVALID_REQUEST", str(exc))
        raise
