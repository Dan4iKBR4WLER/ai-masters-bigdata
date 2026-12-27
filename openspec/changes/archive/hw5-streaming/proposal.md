# Proposal: HW5 Event Streaming, Immutable Predictions, and Monitoring

## Why

HW4 established offline feature materialization, Redis online serving, MLflow model loading, active-version switching, and declared error handling. HW5 (`hw5-stream-v1`) extends that baseline into a standalone `hw5/` project that processes transaction events and prediction requests over Redis Streams with strict ordering, crash-safe atomicity, immutable prediction persistence, pause/resume checkpoints, and operational monitoring with drift, mature-label quality, and persistent alerts.

## What Changes

- Preserves the HW4 infrastructure and offline serving contour (`postgres`, `airflow-init`, `airflow-webserver`, `airflow-scheduler`, `spark-master`, `spark-worker`, `seaweedfs`, `mlflow`, `redis`, `feature-build`, `feature-loader`, `feature-service`, `model-service`, `gateway`), feature windows and half-even rounding, active-model activation, unified JSON error envelope, and read-only input handling.
- Adds two internal services: `stream-worker` (port `8083`) and `monitor` (port `8084`), bringing the Compose stack to 16 services while keeping only `gateway:8080` published externally.
- Replaces model training with initialization-time registration of course-provided pre-trained artifacts (`models/hw4-logistic/<version>/` and `models/hw4-boosting/<version>/`) into MLflow without creating duplicate versions on restart.
- Isolates offline CSV history from streaming state: streaming features, predictions, drift, and mature labels are derived strictly from accepted `hw5:events` entries.
- Adds ordered Redis Streams consumption (`hw5:events`, `hw5:requests`, consumer group `hw5-workers`), schema/identity/closing validation, an entry-ID terminal-outcome journal, educational time control (`POST /admin/time`), contiguous watermarks, single-shot pause/resume checkpoints, and SIGKILL crash recovery.
- Adds immutable prediction storage in Postgres (`hw5.predictions`), `GET /predictions/{request_id}`, choice fixation for features and model pair, resilient waiting when `model-service` is blocked, and live version switching.
- Adds `monitor` endpoints (`GET /monitor/report`, `GET /monitor/alerts`, `POST /monitor/alerts/{id}/ack`), three distinct populations, half-L1 input drift with reference freezing, dual-condition mature labels with cumulative log loss and ROC-AUC, four persistent alert types in Postgres (`hw5.alerts`), and `hw5/runbook.md`.

## Out of Scope

- Automated model retraining, scheduled candidate training, canary/shadow routing, or releasing newly trained versions beyond registering starter artifacts (optional HW6).

## Impact

- Standalone `hw5/` project containing `compose.yaml`, `service/{gateway,feature-service,model-service,stream-worker,monitor}`, `offline/{feature-build,feature-loader}`, `config/models.json`, `versions.json`, `requirements.lock`, `README.md`, and `runbook.md`, sized for 4 vCPU, 16 GiB RAM, and a 120-minute end-to-end runtime budget including restarts and dependency outages.
