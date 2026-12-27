# Design: HW5 Streaming Serving and Monitoring (`hw5-stream-v1`)

This document records technical and structural decisions. Every mandatory observable behavior is specified in `specs/streaming/spec.md`.

## Project Layout and Pinned Versions

- Standalone project root `hw5/` with:
  - `compose.yaml`, `config/models.json`, `versions.json`, `requirements.lock`, `README.md`, `runbook.md`
  - `service/gateway/`, `service/feature-service/`, `service/model-service/`, `service/stream-worker/`, `service/monitor/`
  - `offline/feature-build/`, `offline/feature-loader/`
  - Course-supplied starter artifacts `models/hw4-logistic/<version>/`, `models/hw4-boosting/<version>/`, `versions.json`, and `data/`.
- Input mount uses nested fallback `${HW5_INPUT_DIR:-${HW4_INPUT_DIR:-./input}}:/input:ro` so server checks (`HW5_INPUT_DIR`), local starter checks (`HW4_INPUT_DIR`), and manual runs (`./input`) all resolve read-only.
- Pinned base image digests from `versions.json`:
  - Python: `python:3.12-slim-bookworm@sha256:54c85f3c47607a77f32adec749d3c81d1348bf25833671f512b26a9b6d778cb3`
  - Airflow: `apache/airflow:2.10.5-python3.12@sha256:6499a680a93463846d3a6be980e85d601dc97b0d81e82eed9ef5e5cb9da31b79`
  - Postgres: `postgres:16.6-bookworm@sha256:557fea37a744d5f4c8faab304b0a90858b53ab119735a88c131fd19dab802f36`
  - Redis: `redis:7.4.2-alpine@sha256:02419de7eddf55aa5bcf49efb74e88fa8d931b4d77c07eff8a6b2144472b6952`
  - SeaweedFS: `chrislusf/seaweedfs:4.48@sha256:4e61d15fd35994cb1e43e1e553dff106794841fd9a99ade2fc8c8bfce4d7872d`
- Core Python packages: `python` 3.12, `apache-airflow` 2.10.5, `pyspark` 3.5.4, `mlflow` 2.22.0, `scikit-learn` 1.5.2, `numpy` 1.26.4, `pandas` 2.1.4, `pyarrow` 19.0.0, `joblib` 1.4.2, `boto3` 1.36.3, `redis` 5.2.1, `psycopg2-binary` 2.9.9.
- Offline Airflow DAG ID is `hw4_feature_build` and SeaweedFS bucket is `hw4`.
- Named volumes `postgres_data`, `seaweedfs_data`, `mlflow_data`, and `redis_data` preserve all state across restarts (`redis-server --appendonly yes`).

## Gateway Readiness Before Initial Activation

- Initial activation in HW5 is performed by the checker via `POST /admin/activate` after `docker compose up -d --build --wait` finishes.
- On a clean Postgres volume, `hw4.active_model` starts empty so `ok` stream requests save their fixed features and wait until `POST /admin/activate` sets the active version.
- `gateway` container healthcheck verifies HTTP process liveness (e.g., `/live` returning `200`) rather than failing on an unactivated model, while `GET /health` returns `503` (`not_ready`) until an active version exists and downstream services are healthy.

## State Storage and Atomicity (Postgres + Redis)

- **Postgres (`postgres`)** stores all durable streaming, prediction, and monitoring state under schema `hw5` (alongside `hw4.active_model`):
  - `hw5.stream_clock`: singleton row storing `now`, `closed_until`, `observed_from`, `observed_until`, `reference_from`, `reference_until`, `since_last_advance_received`, `since_last_advance_invalid`, and cumulative event/request counters (`received_total`, `invalid_events`, `conflicts`, `closed_past_rejected`, `duplicates`, `unattributed`, `attributed_new`, `cancellations`, `non_purchase_rows`, `requests_invalid`, `requests_conflict`, `predictions_written`).
  - `hw5.entry_journal`: primary key `(stream_name, entry_id)` recording terminal outcome (`accepted`, `duplicate`, `conflict`, `closed_past`, `invalid_event`, `invalid_request`, `completed`, `replay`) so redelivery of the same Redis Stream entry ID after crash is acknowledged without altering counters or state.
  - `hw5.events_registry`: primary key `event_id` with normalized canonical payload JSON and event day (`YYYY-MM-DD`) for O(1) duplicate/conflict checks.
  - `hw5.client_events`: accepted attributed events (`event_id`, `client_id`, `invoice_id`, `stock_code`, `quantity`, `unit_price`, `invoice_at`, `event_day`, `row_kind` in `purchase`/`cancel`/`non_purchase`) indexed by `(client_id, invoice_at)` and `(event_day)` for exact Decimal streaming features, drift distributions, and mature label lookups.
  - `hw5.rejections`: append-only log (`seq BIGSERIAL`, `entry_id`, `kind`, `reason`, `at TIMESTAMPTZ`) queried newest-first for `GET /stream/rejections?limit=N`.
  - `hw5.request_choices`: primary key `request_id` storing normalized request payload, `entry_id`, `client_id`, `as_of`, `educational_now`, `status_hint` (`ok`/`no_history`), frozen 8-feature JSON, and fixed `(model_name, model_version)` (initially `NULL` if no active version existed yet).
  - `hw5.predictions`: primary key `request_id` storing the immutable final prediction record (`request_id`, `client_id`, `as_of`, `status`, `features`, `model_name`, `model_version`, `probability`, `educational_now`, `created_at`).
  - `hw5.alerts`: `id TEXT PRIMARY KEY` (UUIDv4), `kind`, `severity`, `reason`, `opened_at`, `status` (`open`|`acknowledged`), `acked_at`, plus `conflict_counter_snapshot` (integer, used for `event_conflict` re-open logic).
- **Single-transaction atomicity**:
  - Event processing executes one Postgres transaction that checks `hw5.entry_journal`, validates schema/identity/closing, writes `hw5.events_registry`, `hw5.client_events`, `hw5.rejections` (if rejected/duplicate), `hw5.stream_clock` counters, and `hw5.entry_journal`, then commits. Only after commit (and after `after_state_write` pause if armed) does `stream-worker` execute `XACK`.
  - Request processing saves choice fixation in `hw5.request_choices` in one transaction, invokes `model-service` outside the DB lock, writes the final row to `hw5.predictions` + `hw5.entry_journal` + `predictions_written` in a second transaction, and executes `XACK` only after commit (and after `after_result_write_before_ack` pause if armed).

## Ordered Consumption and Non-Blocking Retry Loop

- `stream-worker` runs a single ordered consumer loop:
  1. On startup, creates consumer group `hw5-workers` at ID `0` with `MKSTREAM` on both `hw5:events` and `hw5:requests`, ignoring `BUSYGROUP`.
  2. Reclaims unacknowledged entries from prior consumers via `XPENDING`/`XCLAIM` (or `XAUTOCLAIM`) and processes pending entries in ascending stream ID order before reading new entries via `XREADGROUP ... >`.
  3. Tracks `last_event_id` and `last_request_id` strictly as contiguous watermarks: the maximum ID such that every stream entry with ID <= watermark has a terminal record in `hw5.entry_journal` and is acknowledged.
  4. When an `ok` request cannot complete (no active model yet or `model-service` blocked), its choice stays saved in `hw5.request_choices`, its original Redis entry stays pending in `XPENDING`, and the loop continues draining events, `no_history` requests, and duplicate replays while retrying waiting `ok` requests until `model-service` succeeds.

## Fast Failure Probes and Resource Budget

- `model-service` uses a fast no-retry HTTP probe (`GET {MLFLOW_TRACKING_URI}/health`, `1.5` s timeout) on `/health` and before serving cached models so MLflow outages return `503 model_unavailable` immediately.
- `feature-service` uses short Redis socket timeouts (`3` s) for fast `503 features_unavailable` and automatic recovery.
- Sized to build and complete all scenarios, restarts, and outage waits within 4 vCPU, 16 GiB RAM, and 120 minutes.
