## ADDED Requirements

### Requirement: Compose service topology and lifecycle
The project SHALL define a single Docker Compose configuration containing exactly 14 required services: 3 one-shot jobs that exit with code 0 and 11 long-running services.

#### Scenario: All 14 services start from one docker compose up
- **WHEN** the stack is started from the project Compose file with `docker compose up`
- **THEN** the Compose project defines `postgres`, `airflow-init`, `airflow-webserver`, `airflow-scheduler`, `spark-master`, `spark-worker`, `seaweedfs`, `mlflow`, `redis`, `gateway`, `feature-service`, `model-service`, `feature-build`, and `feature-loader`
- **AND** `airflow-init`, `feature-build`, and `feature-loader` run to completion and exit with status `0`
- **AND** the remaining 11 services stay running and reach healthy state.

#### Scenario: Persistent volumes preserve state
- **WHEN** containers are stopped and started without deleting volumes
- **THEN** named volumes `postgres_data`, `seaweedfs_data`, `mlflow_data`, and `redis_data` retain database state, S3 Parquet/artifacts, MLflow data, and Redis AOF data.

### Requirement: Network exposure and startup dependency ordering
Only `gateway` SHALL publish a host port (`127.0.0.1:8080:8080`). All other services, including `feature-service` (`8081`) and `model-service` (`8082`), SHALL remain internal to the Compose network, and `gateway` SHALL wait for offline jobs and downstream services.

#### Scenario: Port publication isolation
- **WHEN** Compose configuration and running containers are inspected
- **THEN** `gateway` publishes host binding `127.0.0.1:8080:8080`
- **AND** `feature-service` listens on internal port `8081`, `model-service` listens on internal port `8082`, and neither nor any infrastructure service publishes a host port.

#### Scenario: Startup gating on offline jobs and health checks
- **WHEN** `docker compose up` brings up the stack on a clean environment
- **THEN** `feature-build` starts only after `airflow-webserver`, `airflow-scheduler`, `spark-worker`, `seaweedfs`, and `mlflow` are healthy
- **AND** `feature-loader` starts only after `feature-build` completes successfully and `redis` and `seaweedfs` are healthy
- **AND** `feature-service` waits for healthy `redis` and completed `feature-loader`
- **AND** `model-service` waits for healthy `mlflow` and `seaweedfs` and completed `feature-build`
- **AND** `gateway` starts only after `postgres`, `feature-service`, and `model-service` are healthy and both `feature-build` and `feature-loader` have completed with exit code `0`.

### Requirement: Read-only input directory and request-driven snapshots
The offline pipeline SHALL read the history file (`history.csv.gz`) and `request.json` from `HW4_INPUT_DIR` mounted read-only at `/input`, SHALL NOT modify either file, and SHALL compute features strictly for the snapshots declared in `request.json`.

#### Scenario: Alternate input dataset supplied via HW4_INPUT_DIR
- **WHEN** `HW4_INPUT_DIR` points to a course directory containing `history.csv.gz` (CSV columns `invoice_id`, `stock_code`, `description`, `quantity`, `invoice_at`, `unit_price`, `customer_id`, `country`) and `request.json` with keys `contract_version`, `execution_id`, `dataset_version`, `input_path`, `input_sha256`, `observed_from`, `observed_until`, `history_days` (default `90`), and `snapshots` (array of `{"as_of": "YYYY-MM-DDTHH:MM:SS", "split": "..."}` objects)
- **THEN** `/input` is mounted with `:ro` so writes inside containers are rejected
- **AND** both input files remain byte-for-byte unchanged after execution
- **AND** the pipeline reads `history_days` and the `as_of` entries strictly from `request.json` rather than hardcoded sample dates or clients.

### Requirement: Airflow and Spark offline Parquet materialization
Feature materialization SHALL run in Airflow orchestrating a Spark job and SHALL write a single Parquet file at `offline/features/features.parquet` in SeaweedFS bucket `hw4` with exact non-nullable column names and types.

#### Scenario: Cold run executes Airflow DAG and Spark job
- **WHEN** `feature-build` runs against the started infrastructure
- **THEN** Airflow (`airflow-webserver` and `airflow-scheduler`) triggers DAG `hw4_feature_build` (`schedule=None`, `catchup=False`, `max_active_runs=1`) which ensures Airflow connection `spark_default` (`spark://spark-master:7077`) exists and runs `SparkSubmitOperator`
- **AND** Spark runs with `spark.sql.session.timeZone=UTC`, reads gzipped CSV with `header=true`, `multiLine=true`, and `escape='"'`, finishes with DAG state `success`, and materializes `offline/features/features.parquet` in SeaweedFS bucket `hw4`
- **AND** the Parquet schema has non-nullable columns `client_id` (`string`), `as_of` (`string`, ISO-8601 `YYYY-MM-DDTHH:MM:SS`), `order_count_90d` (`int`), `total_amount_90d` (`decimal(20,6)`), `average_order_amount_90d` (`decimal(20,2)`), `days_since_last_order` (`int`), `distinct_stock_codes_90d` (`int`), `return_rate_90d` (`decimal(10,6)`), `order_count_30d` (`int`), and `total_amount_30d` (`decimal(20,6)`).

### Requirement: Pinned runtime images, packages, and resource budget
The build SHALL use pinned container image digests and core library versions matching the HW4 contract and SHALL be sized to complete the full path within 4 vCPU, 16 GiB RAM, and 90 minutes.

#### Scenario: Resource-constrained cold build and execution
- **WHEN** a fresh environment provides 4 vCPU and 16 GiB RAM with no cached project containers
- **THEN** all images build using Python 3.12, Airflow 2.10.5, PySpark 3.5.4, MLflow 2.22.0, scikit-learn 1.5.2, numpy 1.26.4, pandas 2.1.4, pyarrow 19.0.0, joblib 1.4.2, boto3 1.36.3, redis 5.2.1, and psycopg2-binary 2.9.9
- **AND** the full path from `docker compose up` through offline build, Redis load, model registration, and healthy `gateway` finishes within 90 minutes.

### Requirement: Row classification, filtering, and snapshot population
History rows SHALL trim string columns, parse `invoice_at` as UTC `yyyy-MM-dd'T'HH:mm:ss`, cast `quantity` and `unit_price` to `decimal(20,6)`, discard invalid rows, classify valid rows into purchases and cancellations, and include clients with at least one valid event strictly before `as_of`.

#### Scenario: Valid purchase, cancellation, and excluded rows
- **WHEN** history rows are evaluated for snapshot `as_of`
- **THEN** rows with null/blank `customer_id`, null/blank `invoice_id`, unparseable `invoice_at`, or null `quantity`/`unit_price` are discarded
- **AND** a row whose trimmed `invoice_id` starts with `C` or `c` is classified as a cancellation (`is_cancel`)
- **AND** a non-cancellation row with an integer `quantity` (`quantity == floor(quantity)`), `quantity > 0`, and `unit_price > 0` is classified as a purchase (`is_purchase`)
- **AND** non-cancellation rows with `unit_price <= 0`, `quantity <= 0`, or fractional `quantity` are excluded from population and features
- **AND** a client with only one valid cancellation strictly before `as_of` IS included in that snapshot population, while a client whose only valid events satisfy `invoice_at >= as_of` is excluded.

### Requirement: Half-open windows and eight feature formulas
For each `(client_id, as_of)` in the snapshot population, features SHALL use half-open UTC windows `[as_of - history_days, as_of)` (90 days in the contract) and `[as_of - 30 days, as_of)`, full prior history for `days_since_last_order`, distinct `invoice_id` counts, and half-even decimal rounding (`bround`).

#### Scenario: Boundary timestamps on long and 30-day windows
- **WHEN** a client has purchases at `as_of - 90 days`, `as_of - 30 days`, and exactly at `as_of` (with `history_days = 90`)
- **THEN** the purchase at `as_of` is excluded from both windows and from `days_since_last_order`
- **AND** the purchase at `as_of - 90 days` is included in the 90-day window and excluded from the 30-day window
- **AND** the purchase at `as_of - 30 days` is included in both windows.

#### Scenario: All eight feature computations and zero/empty fallbacks
- **WHEN** the eight features are computed for a client at `as_of`
- **THEN** `order_count_90d` (`int`) is the count of distinct purchase `invoice_id` values in `[as_of - history_days, as_of)` (`0` if none)
- **AND** `total_amount_90d` (`decimal(20,6)`) is the sum of per-line `(quantity * unit_price)` cast to `decimal(20,6)` over purchase rows in the long window (`0.000000` if none)
- **AND** `average_order_amount_90d` (`decimal(20,2)`) is `bround(total_amount_90d / order_count_90d, 2)` half-even (`0.00` when `order_count_90d == 0`)
- **AND** `days_since_last_order` (`int`) is `datediff(to_date(as_of), max(to_date(invoice_at)))` over all purchase rows strictly before `as_of` in full history (`-1` if no prior purchase exists)
- **AND** `distinct_stock_codes_90d` (`int`) is the count of distinct trimmed `stock_code` values over purchase rows only (excluding cancellations) in the long window (`0` if none)
- **AND** `return_rate_90d` (`decimal(10,6)`) is `bround(distinct_cancel_invoices / (order_count_90d + distinct_cancel_invoices), 6)` half-even over the long window (`0.000000` if denominator is `0`)
- **AND** `order_count_30d` (`int`) is the count of distinct purchase `invoice_id` values in `[as_of - 30 days, as_of)` (`0` if none), and `total_amount_30d` (`decimal(20,6)`) is the sum of per-line purchase amounts cast to `decimal(20,6)` in that 30-day window (`0.000000` if none).

### Requirement: Redis key format, JSON encoding, and clean reload
`feature-loader` SHALL load Parquet rows into Redis under keys `hw4:features:<client_id>:<as_of>` as JSON with integer values and fixed-scale decimal strings, SHALL NOT set any TTL, and SHALL remove stale keys on reload.

#### Scenario: JSON encoding and absence of TTL
- **WHEN** `feature-loader` loads a Parquet row for `client_id` and `as_of` (`YYYY-MM-DDTHH:MM:SS`)
- **THEN** Redis stores key `hw4:features:<client_id>:<YYYY-MM-DDTHH:MM:SS>` and canonical date key `hw4:features:<client_id>:<YYYY-MM-DD>`
- **AND** each JSON value includes `client_id`, `as_of` (`YYYY-MM-DDTHH:MM:SS`), `order_count_90d`, `days_since_last_order`, `distinct_stock_codes_90d`, and `order_count_30d` as JSON integers, plus `total_amount_90d` (6 decimals), `average_order_amount_90d` (2 decimals), `return_rate_90d` (6 decimals), and `total_amount_30d` (6 decimals) as fixed-scale decimal strings
- **AND** Redis `TTL` for every `hw4:features:*` key is `-1` (no expiration)
- **AND** Redis set `hw4:clients` contains exactly the distinct `client_id` values present in the loaded Parquet.

#### Scenario: Stale Redis key removed on rerun with new input
- **WHEN** before a rerun Redis contains `hw4:features:OLD_CLIENT:2011-01-01` for a client absent from the new Parquet input
- **THEN** after `feature-loader` succeeds, `hw4:features:OLD_CLIENT:2011-01-01` (and any timestamp variant for `OLD_CLIENT`) no longer exists, `OLD_CLIENT` is absent from `hw4:clients`, and Redis feature keys match the new Parquet exactly with no unrelated keys.

### Requirement: Two MLflow registered models and three-artifact bundle
MLflow SHALL register exactly two models, `hw4-logistic` and `hw4-boosting`, backed by Postgres and SeaweedFS `s3://hw4/mlflow`, where each version includes `pipeline.joblib`, `schema.json`, and `manifest.json` with SHA-256 checksums.

#### Scenario: Model registry contents and artifact bundle verification
- **WHEN** `feature-build` completes on a fresh stack
- **THEN** MLflow contains registered models `hw4-logistic` (`StandardScaler` + `LogisticRegression(C=1.0, max_iter=1000, random_state=2026)`) and `hw4-boosting` (`HistGradientBoostingClassifier(max_iter=50, max_depth=3, learning_rate=0.1, random_state=2026)`), each with version `1`, and no other registered models
- **AND** each model version stores `pipeline.joblib`, `schema.json` (listing all 8 features in exact ordered sequence with `schema_version: "hw4-features-v1"` and `positive_class: 1`), and `manifest.json` (recording `contract_version: "hw4-serving-v1"`, `model_name`, `family`, `model_id`, and `files` with SHA-256 digests for `pipeline.joblib` and `schema.json`).

#### Scenario: Idempotent rerun avoids duplicate model versions
- **WHEN** `feature-build` runs again while `hw4-logistic` and `hw4-boosting` already have registered versions in MLflow
- **THEN** existing registered versions are preserved and no duplicate model versions are created.

### Requirement: Model-service loading, integrity verification, and inference
`model-service` SHALL expose `POST /predict` on internal port `8082`, load artifacts by `(model_name, model_version)` from MLflow without training on request, verify `manifest.json` hashes and `schema.json` feature order, and return a probability in `[0, 1]`.

#### Scenario: Valid inference on registered model
- **WHEN** `POST /predict` receives `{"model_name": "hw4-logistic", "model_version": "1", "features": { ...8 features... }}`
- **THEN** `model-service` verifies every SHA-256 listed in `manifest.json` and checks that `schema.json` feature names and order equal the 8 contract features
- **AND** runs `pipeline.predict_proba` (no fitting or retraining) and returns `200 {"probability": <float>}` with `0.0 <= probability <= 1.0`.

#### Scenario: Unknown model version or incompatible bundle
- **WHEN** `POST /predict` requests a model name/version absent from MLflow
- **THEN** `model-service` returns `404 {"error": {"code": "model_not_found", "message": "..."}}`
- **WHEN** a bundle fails SHA-256 validation, has mismatched feature schema/order, or lacks a required contract feature
- **THEN** `model-service` returns `409 {"error": {"code": "incompatible_model", "message": "..."}}`.

### Requirement: Active model persistence and initial seed in Postgres
Postgres table `hw4.active_model` SHALL persist `model_name`, `model_version`, `activation_id`, `state_id`, and `activated_at`. On an empty database volume, startup SHALL seed `hw4-logistic` version `1` and preserve the latest active record across restarts.

#### Scenario: Clean database volume seeds default active model
- **WHEN** `gateway` starts against a fresh Postgres volume with an empty or absent `hw4.active_model` table
- **THEN** `hw4.active_model` is created with columns `model_name`, `model_version`, `activation_id`, `state_id`, and `activated_at`
- **AND** it contains one row for `model_name="hw4-logistic"`, `model_version="1"`, `activation_id="init-default-hw4-logistic-v1"`, and a non-empty `state_id`.

#### Scenario: Active version survives container restart
- **WHEN** `hw4-boosting` version `1` has been activated and containers are restarted with `postgres_data` preserved
- **THEN** `GET /model`, `GET /health`, and `POST /predict` continue reporting and serving `hw4-boosting` version `1` with the same `activation_id` and `state_id`.

### Requirement: Idempotent activation endpoint and validation
`gateway` SHALL expose `GET /model` and `POST /admin/activate`. Activation SHALL validate the target model version via `model-service` before updating Postgres and SHALL be idempotent by `activation_id`.

#### Scenario: Switching active model with a new activation_id
- **WHEN** `POST /admin/activate` receives `{"model_name": "hw4-boosting", "model_version": "1", "activation_id": "act-001"}`
- **THEN** `gateway` probes `model-service` to verify the version exists and matches the feature schema
- **AND** inserts a new row into `hw4.active_model` with a generated `state_id`
- **AND** returns `200 {"model_name": "hw4-boosting", "model_version": "1", "activation_id": "act-001", "state_id": "<uuid>"}`
- **AND** subsequent `POST /predict` requests use `hw4-boosting` version `1`.

#### Scenario: Replaying the same activation_id
- **WHEN** `POST /admin/activate` is called again with the same `activation_id: "act-001"` and the same `model_name` and `model_version`
- **THEN** no second row or state change is written to `hw4.active_model`
- **AND** the response returns `200` with the exact same `state_id`.

#### Scenario: Conflicting reuse of activation_id or invalid target model
- **WHEN** `POST /admin/activate` reuses an existing `activation_id` with a different `model_name` or `model_version`
- **THEN** it returns `400 {"error": {"code": "invalid_request", "message": "..."}}` and leaves active state unchanged
- **WHEN** `POST /admin/activate` targets a nonexistent model/version
- **THEN** it returns `404 {"error": {"code": "model_not_found", "message": "..."}}` and leaves active state unchanged.

### Requirement: Gateway public endpoints and feature-service contract
`gateway` SHALL expose `GET /health`, `POST /predict`, `POST /predict/batch`, `GET /model`, and `POST /admin/activate` on port `8080`, and `feature-service` SHALL expose `GET /features` on internal port `8081` with exact JSON field contracts.

#### Scenario: Single prediction and feature-service lookup
- **WHEN** `GET /features?client_id=<cid>&as_of=<date>` is called on `feature-service` (accepting `YYYY-MM-DD` or `YYYY-MM-DDTHH:MM:SS`)
- **THEN** it returns `200 {"client_id": "<cid>", "as_of": "<YYYY-MM-DD>", "features": {...8 features...}}`
- **WHEN** `POST /predict` receives `{"client_id": "<cid>", "as_of": "<date>"}` on `gateway` (accepting `YYYY-MM-DD` or `YYYY-MM-DDTHH:MM:SS`)
- **THEN** it returns `200 {"client_id", "as_of", "probability", "model_name", "model_version", "feature_key"}` where `as_of` is normalized to `YYYY-MM-DD`, `feature_key` equals `"hw4:features:<cid>:<YYYY-MM-DD>"`, and `model_name`/`model_version` match `GET /model`.

#### Scenario: Batch prediction preserves length, order, and single version
- **WHEN** `POST /predict/batch` receives `{"items": [item_0, item_1, ..., item_k]}`
- **THEN** `gateway` reads the active model record once before processing the batch
- **AND** returns `200 {"results": [res_0, res_1, ..., res_k]}` with identical length and order as `items`
- **AND** every element in `results` reports the exact same `model_name` and `model_version`.

### Requirement: Unified error envelope and all eight error codes
All error responses across `gateway`, `feature-service`, and `model-service` SHALL use `{"error": {"code": "...", "message": "..."}}` with the eight contract error codes and HTTP statuses, distinguishing `client_not_found` from `feature_not_found`.

#### Scenario: Input validation and distinct 404 lookup errors
- **WHEN** a request has malformed JSON, missing required fields, wrong value types, or an invalid `as_of` date format
- **THEN** the service returns `400 {"error": {"code": "invalid_request", "message": "..."}}`
- **WHEN** `client_id` is absent from `hw4:clients` (no events in history)
- **THEN** `feature-service` and `gateway` return `404 {"error": {"code": "client_not_found", "message": "..."}}`
- **WHEN** `client_id` exists in `hw4:clients` but no feature key exists for the requested `as_of`
- **THEN** `feature-service` and `gateway` return `404 {"error": {"code": "feature_not_found", "message": "..."}}`.

#### Scenario: Complete mapping of eight error codes
- **WHEN** an error condition occurs in any serving endpoint
- **THEN** responses use strictly `invalid_request` (`400`), `client_not_found` (`404`), `feature_not_found` (`404`), `model_not_found` (`404`), `incompatible_model` (`409`), `features_unavailable` (`503`), `model_unavailable` (`503`), or `not_ready` (`503`).

### Requirement: Health endpoints and fast dependency failure handling
`gateway` `/health` SHALL report readiness based on `hw4.active_model`, `feature-service`, and `model-service`. Stopping Redis or MLflow SHALL yield fast `503` declared errors (even for cached models) and services SHALL recover automatically once restarted.

#### Scenario: Gateway healthy vs unready state
- **WHEN** Postgres has an active model row and both `feature-service` and `model-service` return `200` on `/health`
- **THEN** `gateway` `GET /health` returns `200 {"status": "ok", "model_name": "...", "model_version": "..."}`
- **WHEN** `hw4.active_model` is unavailable or either downstream `/health` fails
- **THEN** `gateway` `GET /health` returns `503 {"error": {"code": "not_ready", "message": "..."}}`.

#### Scenario: Redis outage and automatic recovery
- **WHEN** the `redis` container is stopped and `POST /predict` or `GET /features` is requested
- **THEN** `feature-service` and `gateway` return `503 {"error": {"code": "features_unavailable", "message": "..."}}` without crashing
- **WHEN** `redis` is started again
- **THEN** subsequent `/health` and `/predict` calls return `200` without restarting `feature-service` or `gateway`.

#### Scenario: MLflow outage with cached model and automatic recovery
- **WHEN** the active model has already been served and cached in memory, then the `mlflow` container is stopped, and `POST /predict` or `GET /health` on `model-service` is called
- **THEN** `model-service` performs a fast HTTP probe to `{MLFLOW_TRACKING_URI}/health` with a short timeout (~1.5 seconds) and no multi-retry backoff before using its cache
- **AND** returns `503 {"error": {"code": "model_unavailable", "message": "..."}}` promptly (propagated unchanged by `gateway`)
- **WHEN** `mlflow` is started again and becomes healthy
- **THEN** subsequent `/predict` and `/health` calls return `200` without restarting `model-service` or `gateway`.
