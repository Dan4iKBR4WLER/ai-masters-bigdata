from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from common import (
    BUCKET_NAME,
    CONTRACT_VERSION,
    StageError,
    delete_s3_prefix,
    ensure_bucket,
    get_s3_client,
    pretty_json_bytes,
    put_s3_bytes,
    put_s3_file,
    record_stage_error,
    sha256_file,
)
from modeling import build_metric_record

PREDICT_SCRIPT = Path("/opt/airflow/src/predict_bundle.py")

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


def _download_parquet_prefix(s3, prefix: str, target_path: Path) -> None:
    paginator = s3.get_paginator("list_objects_v2")
    keys = []
    for page in paginator.paginate(Bucket=BUCKET_NAME, Prefix=prefix):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".parquet"):
                keys.append(obj["Key"])
    if not keys:
        empty_schema = pa.schema(
            [
                ("customer_id", pa.string()),
                ("as_of", pa.string()),
                ("order_count", pa.int64()),
                ("total_amount", pa.decimal128(20, 6)),
                ("average_order_amount", pa.decimal128(20, 2)),
                ("label", pa.int64()),
                ("split", pa.string()),
            ]
        )
        pq.write_table(pa.Table.from_pylist([], schema=empty_schema), target_path)
        return
    tables = []
    with tempfile.TemporaryDirectory() as tmpdir:
        for idx, key in enumerate(sorted(keys)):
            part_p = Path(tmpdir) / f"part_{idx}.parquet"
            s3.download_file(BUCKET_NAME, key, str(part_p))
            tables.append(pq.read_table(part_p))
    pq.write_table(pa.concat_tables(tables), target_path)


def run_evaluate(**kwargs) -> dict[str, Any]:
    dag_run = kwargs.get("dag_run")
    execution_id = (dag_run.run_id if dag_run else None) or os.environ.get("HW3_EXECUTION_ID", "")
    s3 = get_s3_client()
    ensure_bucket(s3)

    try:
        sel_obj = s3.get_object(Bucket=BUCKET_NAME, Key=f"runs/{execution_id}/selection/selected.json")
        selected = json.loads(sel_obj["Body"].read().decode("utf-8"))
        selected_id = selected["experiment_id"]
        p_train = float(selected["p_train"])

        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            bundle_dir = tmp / "bundle"
            bundle_dir.mkdir(parents=True, exist_ok=True)
            for fname in ("manifest.json", "schema.json", "requirements.lock", "pipeline.joblib"):
                s3.download_file(
                    BUCKET_NAME,
                    f"runs/{execution_id}/selection/bundle/{fname}",
                    str(bundle_dir / fname),
                )

            manifest = json.loads((bundle_dir / "manifest.json").read_text(encoding="utf-8"))
            for entry in manifest.get("files", []):
                f_path = bundle_dir / entry["path"]
                if not f_path.is_file() or sha256_file(f_path) != entry["sha256"]:
                    raise StageError("INVALID_BUNDLE", f"Corrupted bundle file: {entry['path']}")

            test_input_parquet = tmp / "test_examples.parquet"
            _download_parquet_prefix(s3, f"runs/{execution_id}/examples/test/", test_input_parquet)

            selected_pred_parquet = tmp / "selected_preds.parquet"
            proc = subprocess.run(
                [
                    sys.executable,
                    str(PREDICT_SCRIPT),
                    "--bundle-dir",
                    str(bundle_dir),
                    "--input-parquet",
                    str(test_input_parquet),
                    "--output-parquet",
                    str(selected_pred_parquet),
                    "--experiment-id",
                    selected_id,
                ],
                capture_output=True,
                text=True,
                check=False,
            )
            if proc.returncode != 0:
                raise StageError("INVALID_BUNDLE", proc.stderr.strip() or "Bundle inference subprocess failed")

            selected_rows = pq.read_table(selected_pred_parquet).to_pylist()
            all_pred_rows = list(selected_rows)

            if selected_id == "constant":
                baseline_rows = selected_rows
            else:
                test_df = pq.read_table(test_input_parquet).to_pandas()
                baseline_rows = []
                if len(test_df) > 0:
                    test_df = test_df.sort_values(["as_of", "customer_id"], kind="mergesort").reset_index(drop=True)
                    for idx in range(len(test_df)):
                        baseline_rows.append(
                            {
                                "experiment_id": "constant",
                                "customer_id": str(test_df.loc[idx, "customer_id"]),
                                "as_of": str(test_df.loc[idx, "as_of"]),
                                "split": "test",
                                "label": int(test_df.loc[idx, "label"]),
                                "probability": p_train,
                                "in_slice": bool(int(test_df.loc[idx, "order_count"]) == 1),
                            }
                        )
                all_pred_rows.extend(baseline_rows)

            records: list[dict[str, Any]] = []
            for exp_id, role, rows in (
                (selected_id, "selected", selected_rows),
                ("constant", "baseline", baseline_rows),
            ):
                all_labels = [int(r["label"]) for r in rows]
                all_probs = [float(r["probability"]) for r in rows]
                records.append(build_metric_record(exp_id, role, "test", "all", all_labels, all_probs))

                slice_rows = [r for r in rows if bool(r["in_slice"])]
                slice_labels = [int(r["label"]) for r in slice_rows]
                slice_probs = [float(r["probability"]) for r in slice_rows]
                records.append(
                    build_metric_record(exp_id, role, "test", "order_count_eq_1", slice_labels, slice_probs)
                )

            eval_prefix = f"runs/{execution_id}/evaluation/"
            delete_s3_prefix(s3, eval_prefix)

            out_pred_parquet = tmp / "test_predictions.parquet"
            pq.write_table(pa.Table.from_pylist(all_pred_rows, schema=PRED_SCHEMA), out_pred_parquet)
            put_s3_file(s3, f"{eval_prefix}test_predictions.parquet", out_pred_parquet)

            test_metrics_payload = {
                "contract_version": CONTRACT_VERSION,
                "execution_id": execution_id,
                "records": records,
            }
            put_s3_bytes(
                s3,
                f"{eval_prefix}test_metrics.json",
                pretty_json_bytes(test_metrics_payload),
                "application/json",
            )

        return {"status": "evaluated", "selected_experiment_id": selected_id}
    except StageError as exc:
        record_stage_error(s3, execution_id, "evaluate", exc.error_code, exc.message)
        raise
    except Exception as exc:
        record_stage_error(s3, execution_id, "evaluate", "INVALID_BUNDLE", str(exc))
        raise
