# Tasks: HW5 Streaming Serving and Monitoring

## 1. Compose Stack, Layout, and Pre-Trained Models
- [ ] Create `hw5/` structure (`compose.yaml`, `service/{gateway,feature-service,model-service,stream-worker,monitor}`, `offline/{feature-build,feature-loader}`, `config/models.json`, `versions.json`, `requirements.lock`, `README.md`, `runbook.md`).
- [ ] Define all 16 services in `hw5/compose.yaml` with healthchecks on 13 long-running services, 3 one-shot services exiting `0`, only `gateway:8080` published externally, internal ports `8081`–`8084`, and `depends_on` gates.
- [ ] Configure input mount `${HW5_INPUT_DIR:-${HW4_INPUT_DIR:-./input}}:/input:ro`, read `request.json` fields, and verify `input_sha256` whenever non-empty.
- [ ] Register pre-trained `models/hw4-logistic/<version>/` and `models/hw4-boosting/<version>/` bundles (`pipeline.joblib`, `schema.json`, `manifest.json`) in MLflow without training and without duplicating versions on restart.
- [ ] Ensure `gateway` container healthcheck becomes healthy before initial `POST /admin/activate` while keeping `hw4.active_model` unactivated on a clean volume so `ok` requests wait for activation.

## 2. Offline Contour and Refined Feature Rules
- [ ] Preserve HW4 Airflow+Spark Parquet materialization (`offline/features/features.parquet`, DAG `hw4_feature_build`, bucket `hw4`) and Redis feature loader (`feature-loader`) strictly isolated from streaming state.
- [ ] Implement HW5 row classification rules: cancellation requires `C` prefix plus non-zero `quantity` and non-zero `unit_price`; zero quantity or price is neither purchase nor cancellation; empty `customer_id` is `unattributed` and excluded from client state.

## 3. Redis Streams Worker, Validation, and Atomicity
- [ ] Create consumer group `hw5-workers` at ID `0` with `MKSTREAM` on `hw5:events` and `hw5:requests` (ignoring `BUSYGROUP`), read in ascending entry ID order, and reclaim pending entries after restart via `XAUTOCLAIM` or `XPENDING` + `XCLAIM`.
- [ ] Implement 9-field event validation in exact order: schema (`invalid_event`) -> normalized identity (`duplicate` before closing, `conflict`) -> closing (`closed_past`) -> accept (including future events).
- [ ] Implement single-transaction atomic event application (client state, `event_id` registry, counters, rejections log, entry-ID terminal journal) with `XACK` strictly after commit so redelivered entry IDs never double counters or aggregates.
- [ ] Expose `stream-worker:8083` endpoints `GET /health`, `GET /stream/status` (16 fields and counter conservation), and `GET /stream/rejections?limit=N` (newest-first with `id`, `kind`, `reason`, `at`).

## 4. Educational Time, Watermarks, Requests, and Immutable Predictions
- [ ] Initialize `now` and `closed_until` to `observed_from` on clean volume, persist across restarts, and implement `POST /admin/time` enforcing monotonicity, `closed_until <= now`, and `closed_until <= observed_until`.
- [ ] Compute `last_event_id` and `last_request_id` as contiguous terminal watermarks alongside `XPENDING` counts.
- [ ] Implement 3-field `hw5:requests` validation (schema -> identity -> `as_of == now` for new IDs only), choice fixation for features and `(model_name, model_version)`, `no_history` (null fields, no model call) vs `ok` (probability within `1e-9`), and immutable write to Postgres `hw5.predictions` before `XACK`.
- [ ] Expose `gateway` `GET /predictions/{request_id}` returning `200` saved JSON, `200 {"request_id", "status": "pending"}`, or `404 prediction_not_found`.

## 5. Checkpoints, Crash Recovery, Model Outage, and Activation
- [ ] Implement in-memory single-shot `POST /admin/pause`, `GET /admin/pause` (with `detail` JSON object containing both Redis entry ID and payload ID), and `POST /admin/resume` for `after_receive` (with mandatory `kind`), `after_state_write`, `after_choice_write`, and `after_result_write_before_ack`.
- [ ] Handle `model-service` unavailability so `ok` requests stay pending without fake probabilities while events and `no_history` requests proceed, producing exactly one result upon recovery.
- [ ] Preserve `POST /admin/activate` idempotency and persistence so version switching obeys model-pair fixation time without mutating saved predictions or pre-activation choices.
- [ ] Keep fast no-retry MLflow liveness probe (`1.5` s timeout) in `model-service` and short Redis timeouts in `feature-service`.

## 6. Monitoring, Drift, Mature Labels, Alerts, and Runbook
- [ ] Expose `monitor:8084` `GET /health` and `GET /monitor/report` with full schema (`now`, `closed_until`, `input_quality` including `requests_invalid`/`requests_conflict`, `drift`, `predictions`, `stream_health`, `labels`, `quality`), 5-bin probability histogram, and all three distinct populations.
- [ ] Implement half-L1 `order_count_90d` drift across 5-element float proportion arrays for `[0]`, `[1]`, `[2–3]`, `[4–7]`, `[8+]`, reference freezing at `closed_until >= reference_until`, `n == 0` null statistic, `n < 200` `insufficient_data`, and `0.20` threshold.
- [ ] Implement dual-condition label maturity (`now >= t + 30d` AND `closed_until >= t + 30d`), cumulative clipped log loss (`[1e-12, 1 - 1e-12]`), tie-aware ROC-AUC, excluding versions with zero matured labels from `quality.by_version`, and `not_assessed` for single-class sets.
- [ ] Implement Postgres `hw5.alerts`, `GET /monitor/alerts` (newest-first), idempotent `POST /monitor/alerts/{id}/ack` (`404 alert_not_found`), all 4 alert kinds (`drift`, `input_quality`, `event_conflict`, `stream_lag`), no duplicate open alerts per kind, and exact 4-step time-advance evaluation order.
- [ ] Write `hw5/runbook.md` with sections «Алерты», «Реакция», and «Эскалация» distinguishing drift from quality drop.

## 7. Verification
- [ ] Run `openspec list` and `openspec validate hw5-streaming --strict --no-interactive`.
- [ ] Run `sh check.sh HW5` on clean volumes and verify manual end-to-end scenarios (duplicates, conflicts, closed_past, future events, SIGKILL at all 4 checkpoints, model outage, live activation, drift freezing, label maturity, alert ack/reopen).
