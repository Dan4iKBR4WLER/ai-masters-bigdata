from __future__ import annotations

import json
import os
import tempfile
import time
from pathlib import Path

import boto3
import mlflow
import psycopg2
import requests
from botocore.client import Config
from mlflow.tracking import MlflowClient

AIRFLOW_URL = os.environ.get("AIRFLOW_URL", "http://airflow-webserver:8080/api/v1")
AIRFLOW_AUTH = ("hw4", "local-hw4-only")
S3_ENDPOINT = os.environ.get("MLFLOW_S3_ENDPOINT_URL", "http://seaweedfs:8333")
S3_ACCESS_KEY = os.environ.get("AWS_ACCESS_KEY_ID", "local-hw4")
S3_SECRET_KEY = os.environ.get("AWS_SECRET_ACCESS_KEY", "local-hw4-only")
BUCKET_NAME = os.environ.get("HW4_BUCKET", "hw4")
MLFLOW_URI = os.environ.get("MLFLOW_TRACKING_URI", "http://mlflow:5000")
POSTGRES_DSN = os.environ.get("POSTGRES_DSN", "postgresql://airflow:airflow@postgres:5432/airflow")
MODELS_DIR = Path("/app/models")


def _s3():
    return boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT,
        aws_access_key_id=S3_ACCESS_KEY,
        aws_secret_access_key=S3_SECRET_KEY,
        region_name="us-east-1",
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


def _init_postgres(request: dict) -> None:
    obs_from = str(request["observed_from"])[:10]
    obs_until = str(request["observed_until"])[:10]
    ref_from = str(request["reference_from"])[:10]
    ref_until = str(request["reference_until"])[:10]

    conn = psycopg2.connect(POSTGRES_DSN)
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
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS hw5.meta (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    observed_from DATE NOT NULL,
                    observed_until DATE NOT NULL,
                    reference_from DATE NOT NULL,
                    reference_until DATE NOT NULL,
                    now_date DATE NOT NULL,
                    closed_until DATE NOT NULL,
                    received_total BIGINT NOT NULL DEFAULT 0,
                    invalid_events BIGINT NOT NULL DEFAULT 0,
                    conflicts BIGINT NOT NULL DEFAULT 0,
                    closed_past_rejected BIGINT NOT NULL DEFAULT 0,
                    duplicates BIGINT NOT NULL DEFAULT 0,
                    unattributed BIGINT NOT NULL DEFAULT 0,
                    attributed_new BIGINT NOT NULL DEFAULT 0,
                    non_purchase_rows BIGINT NOT NULL DEFAULT 0,
                    cancellations BIGINT NOT NULL DEFAULT 0,
                    window_received BIGINT NOT NULL DEFAULT 0,
                    window_invalid_events BIGINT NOT NULL DEFAULT 0,
                    requests_invalid BIGINT NOT NULL DEFAULT 0,
                    requests_conflict BIGINT NOT NULL DEFAULT 0,
                    predictions_written BIGINT NOT NULL DEFAULT 0,
                    conflict_alert_cursor BIGINT NOT NULL DEFAULT 0
                );
                """
            )
            cur.execute(
                """
                INSERT INTO hw5.meta (
                    id, observed_from, observed_until, reference_from, reference_until, now_date, closed_until
                ) VALUES (1, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (id) DO NOTHING;
                """,
                (obs_from, obs_until, ref_from, ref_until, obs_from, obs_from),
            )
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS hw5.stream_entries (
                    stream TEXT NOT NULL,
                    entry_id TEXT NOT NULL,
                    entry_ms BIGINT NOT NULL,
                    entry_seq BIGINT NOT NULL,
                    outcome TEXT NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    PRIMARY KEY (stream, entry_id)
                );
                """
            )
            cur.execute(
                "CREATE INDEX IF NOT EXISTS idx_hw5_stream_entries_order ON hw5.stream_entries (stream, entry_ms, entry_seq);"
            )
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS hw5.events (
                    event_id TEXT PRIMARY KEY,
                    canonical_payload TEXT NOT NULL,
                    customer_id TEXT,
                    invoice_id TEXT NOT NULL,
                    stock_code TEXT NOT NULL,
                    quantity INTEGER NOT NULL,
                    unit_price NUMERIC(20, 6) NOT NULL,
                    invoice_at TIMESTAMP NOT NULL,
                    invoice_day DATE NOT NULL,
                    row_kind TEXT NOT NULL,
                    is_attributed BOOLEAN NOT NULL,
                    stream_entry_id TEXT NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                );
                """
            )
            cur.execute(
                "CREATE INDEX IF NOT EXISTS idx_hw5_events_cust_day ON hw5.events (customer_id, invoice_day);"
            )
            cur.execute(
                "CREATE INDEX IF NOT EXISTS idx_hw5_events_day ON hw5.events (invoice_day);"
            )
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS hw5.request_choices (
                    request_id TEXT PRIMARY KEY,
                    canonical_payload TEXT NOT NULL,
                    client_id TEXT NOT NULL,
                    as_of DATE NOT NULL,
                    educational_now DATE NOT NULL,
                    outcome_kind TEXT NOT NULL,
                    features_json TEXT,
                    model_name TEXT,
                    model_version TEXT,
                    stream_entry_id TEXT NOT NULL,
                    completed BOOLEAN NOT NULL DEFAULT FALSE,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                );
                """
            )
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS hw5.predictions (
                    request_id TEXT PRIMARY KEY,
                    client_id TEXT NOT NULL,
                    as_of DATE NOT NULL,
                    status TEXT NOT NULL,
                    features_json TEXT,
                    model_name TEXT,
                    model_version TEXT,
                    probability DOUBLE PRECISION,
                    educational_now DATE NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL
                );
                """
            )
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS hw5.rejections (
                    seq BIGSERIAL PRIMARY KEY,
                    id TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    reason TEXT NOT NULL,
                    at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                );
                """
            )
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS hw5.alerts (
                    seq BIGSERIAL PRIMARY KEY,
                    id TEXT NOT NULL UNIQUE,
                    kind TEXT NOT NULL,
                    severity TEXT NOT NULL,
                    reason TEXT NOT NULL,
                    opened_at TIMESTAMPTZ NOT NULL,
                    status TEXT NOT NULL,
                    acked_at TIMESTAMPTZ
                );
                """
            )
    finally:
        conn.close()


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


def _register_shipped_models() -> None:
    os.environ["MLFLOW_TRACKING_URI"] = MLFLOW_URI
    os.environ["MLFLOW_S3_ENDPOINT_URL"] = S3_ENDPOINT
    os.environ["AWS_ACCESS_KEY_ID"] = S3_ACCESS_KEY
    os.environ["AWS_SECRET_ACCESS_KEY"] = S3_SECRET_KEY
    os.environ["AWS_DEFAULT_REGION"] = "us-east-1"

    mlflow.set_tracking_uri(MLFLOW_URI)
    client = MlflowClient(tracking_uri=MLFLOW_URI)
    exp = client.get_experiment_by_name("hw5")
    exp_id = exp.experiment_id if exp else client.create_experiment("hw5")

    for model_dir in sorted(p for p in MODELS_DIR.iterdir() if p.is_dir()):
        model_name = model_dir.name
        try:
            client.get_registered_model(model_name)
        except Exception:
            client.create_registered_model(model_name)

        existing = {str(v.version) for v in client.search_model_versions(f"name='{model_name}'")}

        version_dirs = sorted(
            (p for p in model_dir.iterdir() if p.is_dir() and (p / "pipeline.joblib").is_file()),
            key=lambda p: (int(p.name) if p.name.isdigit() else 0, p.name),
        )
        for vdir in version_dirs:
            ver_name = vdir.name
            if ver_name in existing:
                continue

            pipe_p = vdir / "pipeline.joblib"
            schema_p = vdir / "schema.json"
            manifest_p = vdir / "manifest.json"
            with mlflow.start_run(experiment_id=exp_id, run_name=f"register-{model_name}-v{ver_name}") as run:
                mlflow.set_tags({"model_name": model_name, "version": ver_name, "contract": "hw5-stream-v1"})
                mlflow.log_artifact(str(pipe_p), artifact_path="model")
                mlflow.log_artifact(str(schema_p), artifact_path="model")
                mlflow.log_artifact(str(manifest_p), artifact_path="model")
                mlflow.log_artifact(str(pipe_p))
                mlflow.log_artifact(str(schema_p))
                mlflow.log_artifact(str(manifest_p))

            model_uri = f"runs:/{run.info.run_id}/model"
            client.create_model_version(name=model_name, source=model_uri, run_id=run.info.run_id)


def main() -> None:
    history_path = Path("/input/history.csv.gz")
    request_path = Path("/input/request.json")
    request = json.loads(request_path.read_text(encoding="utf-8"))

    _init_postgres(request)

    s3 = _s3()
    try:
        s3.head_bucket(Bucket=BUCKET_NAME)
    except Exception:
        s3.create_bucket(Bucket=BUCKET_NAME)

    s3.upload_file(str(history_path), BUCKET_NAME, "input/history.csv.gz")
    s3.upload_file(str(request_path), BUCKET_NAME, "input/request.json")

    _wait_airflow_and_spark()
    run_id = f"hw5_build_{request['execution_id']}_{int(time.time())}"
    _trigger_and_wait_dag(run_id)

    resp = s3.list_objects_v2(Bucket=BUCKET_NAME, Prefix="offline/features/features_tmp/")
    part_keys = [obj["Key"] for obj in resp.get("Contents", []) if obj["Key"].endswith(".parquet")]
    if not part_keys:
        raise RuntimeError("No parquet file generated by Spark")

    with tempfile.TemporaryDirectory() as tmpdir:
        local_parquet = Path(tmpdir) / "features.parquet"
        s3.download_file(BUCKET_NAME, sorted(part_keys)[0], str(local_parquet))
        s3.upload_file(str(local_parquet), BUCKET_NAME, "offline/features/features.parquet")

    _register_shipped_models()
    print("HW5 feature-build completed successfully.")


if __name__ == "__main__":
    main()
