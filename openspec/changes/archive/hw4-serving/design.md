# Design: HW4 Serving Architecture (`hw4-serving-v1`)

This document records technical choices and runtime wiring. All mandatory observable behavior is specified in `specs/serving/spec.md`.

## Stack and Pinned Versions

Base container images (by digest):
- Python: `python:3.12-slim-bookworm@sha256:54c85f3c47607a77f32adec749d3c81d1348bf25833671f512b26a9b6d778cb3`
- Postgres: `postgres:16.6-bookworm@sha256:557fea37a744d5f4c8faab304b0a90858b53ab119735a88c131fd19dab802f36`
- Redis: `redis:7.4.2-alpine@sha256:02419de7eddf55aa5bcf49efb74e88fa8d931b4d77c07eff8a6b2144472b6952`
- SeaweedFS: `chrislusf/seaweedfs:4.48@sha256:4e61d15fd35994cb1e43e1e553dff106794841fd9a99ade2fc8c8bfce4d7872d`

Core Python package versions:
- `python` 3.12, `apache-airflow` 2.10.5, `pyspark` 3.5.4, `mlflow` 2.22.0, `scikit-learn` 1.5.2, `numpy` 1.26.4, `pandas` 2.1.4, `pyarrow` 19.0.0, `joblib` 1.4.2, `boto3` 1.36.3, `redis` 5.2.1, `psycopg2-binary` 2.9.9.
- Serving runtime packages: `fastapi==0.115.6`, `uvicorn==0.34.0`, `sqlalchemy>=2.0.25,<2.1`, `httpx`.
- Spark S3A JARs: `hadoop-aws-3.3.4.jar` and `aws-java-sdk-bundle-1.12.262.jar` mounted on driver and executor classpaths.

## Service Topology and Internal Wiring

- **Postgres (`postgres`)**: user `airflow`, password `airflow`, default DB `airflow` (hosts Airflow metadata and schema `hw4` table `hw4.active_model`). The `mlflow` container creates database `mlflow` on startup if it does not yet exist.
- **SeaweedFS (`seaweedfs`)**: S3 endpoint `http://seaweedfs:8333`, master health endpoint `http://localhost:9333/`, bucket `hw4`, path-style S3v4 addressing, local credentials `local-hw4` / `local-hw4-only`.
- **Airflow (`airflow-init`, `airflow-webserver`, `airflow-scheduler`)**: `LocalExecutor`, `AIRFLOW__CORE__LOAD_EXAMPLES=false`, basic auth backend enabled, admin user `hw4` / `local-hw4-only`, API URL `http://airflow-webserver:8080/api/v1`.
- **Spark (`spark-master`, `spark-worker`)**: standalone cluster on `spark://spark-master:7077`; worker health at `:8081`, master JSON status at `http://spark-master:8080/json/`.
- **MLflow (`mlflow`)**: `MLFLOW_BACKEND_STORE_URI=postgresql+psycopg2://airflow:airflow@postgres:5432/mlflow`, `MLFLOW_DEFAULT_ARTIFACT_ROOT=s3://hw4/mlflow`, port `5000`, health at `http://localhost:5000/health`.
- **Redis (`redis`)**: started with `redis-server --appendonly yes`, URL `redis://redis:6379/0`, persistent volume `redis_data`.

## Offline Pipeline Design

- `feature-build` ensures bucket `hw4` exists, uploads `/input/history.csv.gz` and `/input/request.json` to `s3://hw4/input/`, waits until Airflow API exposes DAG `hw4_feature_build` and Spark reports an `ALIVE` worker, unpauses the DAG, triggers a run scoped by `execution_id`, and polls until `success`.
- Airflow DAG `hw4_feature_build` (`schedule=None`, `catchup=False`, `max_active_runs=1`) runs two sequential tasks: `setup_conn` (ensures connection `spark_default` points to `spark://spark-master:7077`) followed by `SparkSubmitOperator` (`build_features`) with `spark.hadoop.mapreduce.fileoutputcommitter.marksuccessfuljobs=false` and S3A env vars.
- Spark runs with `spark.sql.session.timeZone=UTC` and S3A path-style access (`SimpleAWSCredentialsProvider`, SSL disabled). It parses `request.json` (`history_days` and `snapshots`), reads `history.csv.gz` with `header=true`, `multiLine=true`, `escape='"'`, trims string columns, computes per-snapshot aggregations with `countDistinct(invoice_id)` and `bround`, unions snapshots, and writes a single part file (`coalesce(1)`) under `offline/features/features_tmp/`. `feature-build` copies that file to `s3://hw4/offline/features/features.parquet`.
- After Parquet materialization, `feature-build` computes 30-day forward binary labels (`[as_of, as_of + 30d)` purchase presence) for training and registers `hw4-logistic` and `hw4-boosting` in MLflow experiment `hw4` if no version exists yet for each model name.
  - `hw4-logistic`: `Pipeline([("scaler", StandardScaler()), ("estimator", LogisticRegression(C=1.0, max_iter=1000, random_state=2026))])`.
  - `hw4-boosting`: `Pipeline([("estimator", HistGradientBoostingClassifier(max_iter=50, max_depth=3, learning_rate=0.1, random_state=2026))])`.
  - If the training slice has only one label class, minimal synthetic fallback rows are appended only during bootstrap fitting so both estimators can fit without crashing.
- Artifacts are uploaded under `model/` (`pipeline.joblib`, `schema.json`, `manifest.json`), where `model_id` is SHA-256 of the sorted JSON list `[{"path","sha256"}, ...]` for `pipeline.joblib` and `schema.json`.
- `feature-loader` downloads `offline/features/features.parquet`, removes any stale `hw4:features:*` keys and rebuilds `hw4:clients`, writes feature JSON payloads with no TTL, and exits `0`.

## Serving and Failure-Handling Decisions

- **Redis key layout**: `hw4:features:<client_id>:<as_of>` holds a JSON object with `client_id`, `as_of` (`YYYY-MM-DDTHH:MM:SS`), and the 8 feature values (JSON ints for integers, fixed-scale decimal strings for decimals). `feature-loader` writes both the full timestamp key (`YYYY-MM-DDTHH:MM:SS`) and the canonical date key (`YYYY-MM-DD`); `gateway` reports `feature_key` as `hw4:features:<client_id>:<YYYY-MM-DD>`. Set `hw4:clients` tracks all known clients from history.
- **Postgres active model bootstrap**: on `gateway` startup, `hw4` schema and `hw4.active_model` table (`id BIGSERIAL PRIMARY KEY`, `model_name TEXT`, `model_version TEXT`, `activation_id TEXT UNIQUE`, `state_id TEXT`, `activated_at TIMESTAMPTZ DEFAULT NOW()`) are created if missing. If the table is empty, `hw4-logistic` version `"1"` with `activation_id="init-default-hw4-logistic-v1"` and deterministic UUIDv5 `state_id` is inserted. Subsequent activations generate UUIDv4 `state_id`.
- **Fast MLflow liveness probe (no retries)**: `MlflowClient` performs internal HTTP retries with backoff when MLflow is down, which can stall requests past gateway/checker timeouts. Therefore `model-service` executes a direct HTTP `GET {MLFLOW_TRACKING_URI}/health` with `1.5` second timeout and zero retries inside `/health` and before serving any cached model from memory. Failures immediately return `503` with `{"error": {"code": "model_unavailable", "message": "..."}}`.
- **Redis timeouts**: `feature-service` configures `socket_timeout=3` and `socket_connect_timeout=3` on the Redis client so outages fail fast with `503 features_unavailable` and recover automatically once Redis returns.
- **Gateway `/health` error format**: when `hw4.active_model` is uninitialized or either downstream service fails its health check, `gateway` returns HTTP `503` using the unified error envelope `{"error": {"code": "not_ready", "message": "..."}}`.
- **Resource envelope**: designed to build and complete the full cold path from `docker compose up` to healthy `gateway` within 4 vCPU, 16 GiB RAM, and 90 minutes.
