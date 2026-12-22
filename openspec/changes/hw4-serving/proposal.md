# Proposal: HW4 Online Feature Store and Model Serving

## Why

HW3 established offline training and evaluation on top of Postgres, Airflow, Spark, MLflow, and SeaweedFS. HW4 extends that foundation into a reproducible serving stack that materializes point-in-time customer features into an online store, serves predictions from registered MLflow model bundles, manages active model version transitions durably and idempotently, and reports declared errors cleanly when dependencies fail.

## What Changes

- Preserves the HW3 core infrastructure (`postgres`, `airflow`, `spark`, `mlflow`, `seaweedfs`), the HW3 input history schema (`history.csv.gz`), and read-only handling of the course input directory (`HW4_INPUT_DIR`).
- Adds an offline feature-build job (`feature-build`) orchestrated through Airflow and Spark that materializes `offline/features/features.parquet` in SeaweedFS bucket `hw4` and trains/registers exactly two MLflow models (`hw4-logistic` and `hw4-boosting`) with verified artifact bundles (`pipeline.joblib`, `schema.json`, `manifest.json`).
- Adds Redis (`redis`) as the online feature store and a one-shot loader (`feature-loader`) that publishes Parquet feature vectors to Redis keys without TTL and maintains client membership for distinguishing unknown clients from missing snapshots.
- Adds three HTTP services: `feature-service` (internal port `8081`), `model-service` (internal port `8082`), and `gateway` (public port `127.0.0.1:8080`).
- Adds persistent active-model state in Postgres (`hw4.active_model`) with initial seeding, idempotent activation (`POST /admin/activate`), and survival across container restarts with preserved volumes.
- Standardizes HTTP error responses under a uniform JSON envelope with eight declared error codes and fast health/failure detection for Redis and MLflow outages.

## Out of Scope

- Streaming event ingestion, online incremental feature updates, event-id deduplication, closed-day handling, monitoring/drift checks, and mature-label evaluation (HW5).
- Automated model retraining, scheduled version promotion, canary/shadow traffic splitting, or releasing additional model versions beyond initial bootstrap registration (optional HW6).

## Impact

- Self-contained Docker Compose project defining 14 named services (3 one-shot, 11 long-running), 4 named volumes (`postgres_data`, `seaweedfs_data`, `mlflow_data`, `redis_data`), pinned base image digests and package versions, and resource target 4 vCPU / 16 GiB RAM / 90 minutes end-to-end.
