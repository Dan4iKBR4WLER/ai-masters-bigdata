from __future__ import annotations

import hashlib
import json
import os
import tempfile
import time
from datetime import datetime, timedelta
from pathlib import Path

import boto3
import joblib
import mlflow
import mlflow.pyfunc
import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import requests
from botocore.client import Config
from mlflow.tracking import MlflowClient
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

AIRFLOW_URL = os.environ.get("AIRFLOW_URL", "http://airflow-webserver:8080/api/v1")
AIRFLOW_AUTH = ("hw4", "local-hw4-only")
S3_ENDPOINT = os.environ.get("MLFLOW_S3_ENDPOINT_URL", "http://seaweedfs:8333")
S3_ACCESS_KEY = os.environ.get("AWS_ACCESS_KEY_ID", "local-hw4")
S3_SECRET_KEY = os.environ.get("AWS_SECRET_ACCESS_KEY", "local-hw4-only")
BUCKET_NAME = os.environ.get("HW4_BUCKET", "hw4")
MLFLOW_URI = os.environ.get("MLFLOW_TRACKING_URI", "http://mlflow:5000")

FEATURE_NAMES = [
    "order_count_90d",
    "total_amount_90d",
    "average_order_amount_90d",
    "days_since_last_order",
    "distinct_stock_codes_90d",
    "return_rate_90d",
    "order_count_30d",
    "total_amount_30d",
]


def _s3():
    return boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT,
        aws_access_key_id=S3_ACCESS_KEY,
        aws_secret_access_key=S3_SECRET_KEY,
        region_name="us-east-1",
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def _wait_airflow_and_spark() -> None:
    session = requests.Session()
    session.auth = AIRFLOW_AUTH
    for _ in range(120):
        try:
            r = session.get(f"{AIRFLOW_URL}/dags/hw4_feature_build/details", timeout=5)
            s = requests.get("http://spark-master:8080/json/", timeout=5)
            if r.status_code == 200 and s.status_code == 200:
                workers = s.json().get("workers", [])
                if any(w.get("state") == "ALIVE" for w in workers):
                    session.patch(f"{AIRFLOW_URL}/dags/hw4_feature_build", json={"is_paused": False}, timeout=5)
                    return
        except Exception:
            pass
        time.sleep(2)
    raise RuntimeError("Airflow or Spark did not become ready in time")


def _trigger_and_wait_dag(run_id: str) -> None:
    session = requests.Session()
    session.auth = AIRFLOW_AUTH
    resp = session.post(
        f"{AIRFLOW_URL}/dags/hw4_feature_build/dagRuns",
        json={"dag_run_id": run_id, "conf": {}},
        timeout=10,
    )
    if resp.status_code not in (200, 201, 409):
        raise RuntimeError(f"Failed to trigger DAG: {resp.status_code} {resp.text}")

    for _ in range(900):
        st_resp = session.get(f"{AIRFLOW_URL}/dags/hw4_feature_build/dagRuns/{run_id}", timeout=10)
        st_resp.raise_for_status()
        state = st_resp.json().get("state")
        if state == "success":
            return
        if state == "failed":
            raise RuntimeError(f"Airflow DAG run {run_id} failed")
        time.sleep(2)
    raise RuntimeError(f"Airflow DAG run {run_id} timed out")


def _train_and_register_models(df: pd.DataFrame, history_path: Path) -> None:
    os.environ["MLFLOW_TRACKING_URI"] = MLFLOW_URI
    os.environ["MLFLOW_S3_ENDPOINT_URL"] = S3_ENDPOINT
    os.environ["AWS_ACCESS_KEY_ID"] = S3_ACCESS_KEY
    os.environ["AWS_SECRET_ACCESS_KEY"] = S3_SECRET_KEY
    os.environ["AWS_DEFAULT_REGION"] = "us-east-1"

    mlflow.set_tracking_uri(MLFLOW_URI)
    client = MlflowClient(tracking_uri=MLFLOW_URI)
    exp = client.get_experiment_by_name("hw4")
    exp_id = exp.experiment_id if exp else client.create_experiment("hw4")

    hist = pd.read_csv(history_path, compression="gzip")
    hist["customer_id"] = hist["customer_id"].astype(str).str.strip()
    hist["invoice_id"] = hist["invoice_id"].astype(str).str.strip()
    hist["invoice_dt"] = pd.to_datetime(hist["invoice_at"].astype(str).str.strip(), format="%Y-%m-%dT%H:%M:%S")
    purchases = hist[
        (~hist["invoice_id"].str.upper().str.startswith("C"))
        & (hist["customer_id"] != "")
        & (hist["customer_id"].notna())
        & (hist["quantity"] > 0)
        & (hist["unit_price"] > 0)
    ]

    labels = []
    for _, row in df.iterrows():
        cid = str(row["client_id"])
        as_of_dt = datetime.strptime(str(row["as_of"]), "%Y-%m-%dT%H:%M:%S")
        end_dt = as_of_dt + timedelta(days=30)
        has_future = ((purchases["customer_id"] == cid) & (purchases["invoice_dt"] >= as_of_dt) & (purchases["invoice_dt"] < end_dt)).any()
        labels.append(1 if has_future else 0)

    X = pd.DataFrame()
    for col in FEATURE_NAMES:
        X[col] = df[col].apply(lambda v: float(v)).astype("float64")
    y = np.array(labels, dtype=np.int64)

    if len(np.unique(y)) < 2:
        X = pd.concat([X, X.iloc[[0]] * 0.0], ignore_index=True)
        y = np.append(y, 1 - int(y[0]) if len(y) > 0 else 1)
    if len(np.unique(y)) < 2:
        X = pd.concat([X, X.iloc[[0]] + 1.0], ignore_index=True)
        y = np.append(y, 1 - int(y[0]))

    models_cfg = json.loads(Path("/app/config/models.json").read_text(encoding="utf-8"))
    schema_obj = {
        "schema_version": "hw4-features-v1",
        "positive_class": 1,
        "features": models_cfg["features"],
    }

    specs = [
        (
            "hw4-logistic",
            "logistic",
            Pipeline([("scaler", StandardScaler()), ("estimator", LogisticRegression(C=1.0, max_iter=1000, random_state=2026))]),
        ),
        (
            "hw4-boosting",
            "boosting",
            Pipeline([("estimator", HistGradientBoostingClassifier(max_iter=50, max_depth=3, learning_rate=0.1, random_state=2026))]),
        ),
    ]

    for model_name, family, pipe in specs:
        try:
            client.get_registered_model(model_name)
        except Exception:
            client.create_registered_model(model_name)

        versions = client.search_model_versions(f"name='{model_name}'")
        if versions:
            continue

        pipe.fit(X, y)
        with mlflow.start_run(experiment_id=exp_id, run_name=f"train-{model_name}") as run:
            mlflow.set_tags({"model_name": model_name, "family": family, "contract": "hw4-serving-v1"})
            with tempfile.TemporaryDirectory() as tmpdir:
                bdir = Path(tmpdir)
                pipe_p = bdir / "pipeline.joblib"
                schema_p = bdir / "schema.json"
                joblib.dump(pipe, pipe_p)
                schema_p.write_text(json.dumps(schema_obj, indent=2) + "\n", encoding="utf-8")

                files_list = sorted(
                    [
                        {"path": "pipeline.joblib", "sha256": _sha256_file(pipe_p)},
                        {"path": "schema.json", "sha256": _sha256_file(schema_p)},
                    ],
                    key=lambda item: item["path"],
                )
                model_id = hashlib.sha256(
                    json.dumps(files_list, sort_keys=True, separators=(",", ":")).encode("utf-8")
                ).hexdigest()
                manifest_obj = {
                    "contract_version": "hw4-serving-v1",
                    "model_name": model_name,
                    "family": family,
                    "model_id": model_id,
                    "files": files_list,
                }
                manifest_p = bdir / "manifest.json"
                manifest_p.write_text(json.dumps(manifest_obj, indent=2) + "\n", encoding="utf-8")

                mlflow.log_artifact(str(pipe_p), artifact_path="model")
                mlflow.log_artifact(str(schema_p), artifact_path="model")
                mlflow.log_artifact(str(manifest_p), artifact_path="model")
                mlflow.log_artifact(str(pipe_p))
                mlflow.log_artifact(str(schema_p))
                mlflow.log_artifact(str(manifest_p))

            model_uri = f"runs:/{run.info.run_id}/model"
            mv = client.create_model_version(name=model_name, source=model_uri, run_id=run.info.run_id)
            client.set_model_version_tag(model_name, str(mv.version), "model_id", model_id)


def main() -> None:
    s3 = _s3()
    try:
        s3.head_bucket(Bucket=BUCKET_NAME)
    except Exception:
        s3.create_bucket(Bucket=BUCKET_NAME)

    history_path = Path("/input/history.csv.gz")
    request_path = Path("/input/request.json")
    request = json.loads(request_path.read_text(encoding="utf-8"))

    s3.upload_file(str(history_path), BUCKET_NAME, "input/history.csv.gz")
    s3.upload_file(str(request_path), BUCKET_NAME, "input/request.json")

    _wait_airflow_and_spark()
    run_id = f"hw4_build_{request['execution_id']}_{int(time.time())}"
    _trigger_and_wait_dag(run_id)

    resp = s3.list_objects_v2(Bucket=BUCKET_NAME, Prefix="offline/features/features_tmp/")
    part_keys = [obj["Key"] for obj in resp.get("Contents", []) if obj["Key"].endswith(".parquet")]
    if not part_keys:
        raise RuntimeError("No parquet file generated by Spark")

    with tempfile.TemporaryDirectory() as tmpdir:
        local_parquet = Path(tmpdir) / "features.parquet"
        s3.download_file(BUCKET_NAME, sorted(part_keys)[0], str(local_parquet))
        s3.upload_file(str(local_parquet), BUCKET_NAME, "offline/features/features.parquet")
        df = pq.read_table(local_parquet).to_pandas()

    _train_and_register_models(df, history_path)
    print(f"Successfully built {len(df)} feature rows and registered models.")


if __name__ == "__main__":
    main()
