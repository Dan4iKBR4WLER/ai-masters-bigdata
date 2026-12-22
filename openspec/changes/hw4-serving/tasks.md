# Tasks: HW4 Serving (`hw4-serving-v1`)

## 1. Compose Stack and Infrastructure
- [ ] Define `hw4/compose.yaml` with all 14 required services (`postgres`, `airflow-init`, `airflow-webserver`, `airflow-scheduler`, `spark-master`, `spark-worker`, `seaweedfs`, `mlflow`, `redis`, `gateway`, `feature-service`, `model-service`, `feature-build`, `feature-loader`) and named volumes (`postgres_data`, `seaweedfs_data`, `mlflow_data`, `redis_data`).
- [ ] Pin base image digests (Python 3.12, Postgres 16.6, Redis 7.4.2, SeaweedFS 4.48) and package versions within the 4 vCPU / 16 GiB / 90-minute budget.
- [ ] Publish only `gateway` at `127.0.0.1:8080:8080`; keep `feature-service` (`8081`), `model-service` (`8082`), and infrastructure services internal.
- [ ] Wire `depends_on` health checks and `service_completed_successfully` gates for `feature-build`, `feature-loader`, `feature-service`, `model-service`, and `gateway`.
- [ ] Mount `${HW4_INPUT_DIR}` read-only at `/input:ro` in `feature-build`.

## 2. Offline Feature Build (Airflow + Spark)
- [ ] Implement Airflow DAG `hw4_feature_build` executing Spark feature aggregation from `history.csv.gz` and `request.json` snapshots.
- [ ] Implement row classification (purchase vs cancellation), filtering (non-empty `customer_id`, `unit_price > 0`), and population rules (clients with ≥1 valid event strictly before `as_of`).
- [ ] Implement `[as_of - 90d, as_of)` and `[as_of - 30d, as_of)` windows and all 8 feature formulas with `days_since_last_order` over full history (`-1` fallback), `return_rate_90d` over distinct invoices (`0.000000` fallback), `average_order_amount_90d` (`0.00` fallback), and half-even decimal rounding.
- [ ] Materialize `offline/features/features.parquet` in SeaweedFS bucket `hw4` with exact column names and types.

## 3. Redis Online Feature Store
- [ ] Implement one-shot `feature-loader` downloading `offline/features/features.parquet`, clearing stale `hw4:features:*` keys, and rebuilding `hw4:clients`.
- [ ] Encode integers as JSON ints and decimals as fixed-scale decimal strings without TTL under `hw4:features:<client_id>:<as_of>` (supporting date and ISO timestamp keys).
- [ ] Confirm rerun against a smaller input removes obsolete client keys and matches the new Parquet exactly.

## 4. MLflow Models and Artifact Bundles
- [ ] Train and register exactly `hw4-logistic` and `hw4-boosting` in MLflow (Postgres backend, `s3://hw4/mlflow` artifact root) without creating duplicate versions on rerun.
- [ ] Log `pipeline.joblib`, `schema.json` (ordered 8 features), and `manifest.json` (SHA-256 digests and `model_id`) for each model version.

## 5. Serving Services and Active Model State
- [ ] Implement `feature-service` (`:8081`) with `GET /health` and `GET /features`, checking Redis membership (`hw4:clients`) before key lookup to separate `client_not_found` from `feature_not_found`, and short Redis timeouts.
- [ ] Implement `model-service` (`:8082`) with `GET /health` and `POST /predict`, SHA-256 and schema verification, no training on request, probability clamped to `[0, 1]`, and fast no-retry HTTP check to `{MLFLOW_TRACKING_URI}/health` (`1.5` s timeout) even when serving from cache.
- [ ] Implement `gateway` (`:8080`) with `hw4.active_model` table creation and default `hw4-logistic` v1 seeding on clean volume.
- [ ] Implement `GET /health`, `GET /model`, `POST /admin/activate` (probe + idempotent by `activation_id` + conflict check), `POST /predict` (with `feature_key`), and `POST /predict/batch` (length, order, single `model_version`).
- [ ] Standardize all error responses to `{"error": {"code": "...", "message": "..."}}` covering all 8 declared error codes.

## 6. Verification Checklist
- [ ] Cold `docker compose up` finishes cleanly (`airflow-init`, `feature-build`, `feature-loader` exit `0`; `gateway` healthy).
- [ ] Parquet values and Redis JSON values match independent calculations on window boundaries, cancellation-only clients, zero-price exclusions, and rounding cases.
- [ ] `POST /predict`, `POST /predict/batch`, `GET /features`, `GET /model`, and `GET /health` match contract schemas.
- [ ] `POST /admin/activate` switches to `hw4-boosting` v1, replays the same `activation_id` with identical `state_id`, rejects conflicting reuse (`400`), and survives container restarts with preserved volumes.
- [ ] Error checks pass: `400 invalid_request`, `404 client_not_found`, `404 feature_not_found`, `404 model_not_found`, `409 incompatible_model`.
- [ ] Stopping `redis` returns `503 features_unavailable` and recovers automatically; stopping `mlflow` (with model already cached) returns `503 model_unavailable` quickly and recovers automatically.
- [ ] Validate OpenSpec package strictly (`openspec validate hw4-serving --strict --no-interactive`).
