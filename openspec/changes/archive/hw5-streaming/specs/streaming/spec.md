## ADDED Requirements

### Requirement: 16-service Compose topology, ports, and lifecycle
The `hw5/` project (`hw5-stream-v1`) SHALL define a single `compose.yaml` with 16 named services (3 one-shot jobs exiting `0` and 13 long-running services with healthchecks), publishing only `gateway:8080` externally and keeping ports `8081`–`8084` and infrastructure internal.

#### Scenario: All 16 services start cleanly and enforce dependency order
- **WHEN** `docker compose up -d --build --wait` runs on a clean environment
- **THEN** the Compose file defines `postgres`, `airflow-init`, `airflow-webserver`, `airflow-scheduler`, `spark-master`, `spark-worker`, `seaweedfs`, `mlflow`, `redis`, `gateway`, `feature-service`, `model-service`, `stream-worker`, `monitor`, `feature-build`, and `feature-loader`
- **AND** `airflow-init`, `feature-build`, and `feature-loader` finish with exit code `0`, while all 13 long-running services stay healthy
- **AND** only `gateway` publishes host port `127.0.0.1:8080:8080`, while `feature-service` (`8081`), `model-service` (`8082`), `stream-worker` (`8083`), and `monitor` (`8084`) remain internal to the Compose network
- **AND** `gateway` waits for `feature-build` and `feature-loader` to exit `0`, while `stream-worker` and `monitor` wait for healthy `redis` and `postgres`
- **AND** `gateway`'s container healthcheck turns healthy before the checker issues the initial `POST /admin/activate`.

#### Scenario: Project tree, pinned versions, and resource envelope
- **WHEN** the project directory and cold execution are checked on 4 vCPU and 16 GiB RAM
- **THEN** `hw5/` contains `compose.yaml`, `service/{gateway,feature-service,model-service,stream-worker,monitor}`, `offline/{feature-build,feature-loader}`, `config/models.json`, `versions.json`, `requirements.lock`, `README.md`, and `runbook.md`
- **AND** containers use pinned base images (Python 3.12, Airflow 2.10.5, Postgres 16.6, Redis 7.4.2, SeaweedFS 4.48) and package versions from `versions.json`, completing the full path (including restarts and model-outage waits) within 120 minutes.

### Requirement: Read-only input, SHA-256 check, and offline/stream state isolation
The offline contour SHALL read `history.csv.gz` and `request.json` from `/input` mounted read-only via `${HW5_INPUT_DIR:-${HW4_INPUT_DIR:-./input}}:/input:ro`, verify `input_sha256` when non-empty, and keep streaming state strictly isolated from CSV history.

#### Scenario: Conditional SHA-256 verification and read-only mount
- **WHEN** `HW5_INPUT_DIR` (or fallback `HW4_INPUT_DIR` / `./input`) provides `history.csv.gz` and `request.json` containing `observed_from`, `observed_until`, `reference_from`, `reference_until`, `snapshots`, and `input_sha256`
- **THEN** `/input` is mounted `:ro`, neither file is modified, and offline Airflow DAG `hw4_feature_build` + Spark materialize `offline/features/features.parquet` in SeaweedFS bucket `hw4` strictly for `snapshots` from `request.json`
- **AND** when `input_sha256` is non-empty, its SHA-256 digest is verified against `history.csv.gz` (failing on mismatch); when empty, verification is skipped.

#### Scenario: CSV history does not leak into streaming features or monitor
- **WHEN** a customer purchase exists in `/input/history.csv.gz` and is materialized into offline Parquet/Redis keys, but is never sent to `hw5:events`
- **THEN** `stream-worker` and `monitor` do NOT include that purchase in streaming feature aggregates, predictions, drift populations, or mature labels, and never load stream events from files.

### Requirement: Pre-trained model registration without training
HW5 SHALL NOT train models. Initialization SHALL register starter artifacts from `models/hw4-logistic/<version>/` and `models/hw4-boosting/<version>/` into MLflow under matching model names and directory-named versions idempotently.

#### Scenario: First init registers models and restart creates no duplicates
- **WHEN** `feature-build` initializes MLflow with `models/hw4-logistic/1/` and `models/hw4-boosting/1/` (each containing `pipeline.joblib`, `schema.json`, `manifest.json`)
- **THEN** MLflow registers `hw4-logistic` version `1` and `hw4-boosting` version `1` with all three artifacts intact and SHA-256 checksums verified by `manifest.json`, without running model fitting
- **WHEN** `docker compose up` is executed again on preserved volumes
- **THEN** no additional model versions are created in MLflow.

### Requirement: Refined HW5 row classification and feature formulas
Row classification SHALL keep HW4 windows `[as_of - 90d, as_of)` and `[as_of - 30d, as_of)` and half-even Decimal rounding while enforcing HW5 rules for cancellations, zero quantity/price rows, and empty `customer_id`.

#### Scenario: Purchase, cancellation, non-purchase, and unattributed rows
- **WHEN** events or history rows are classified
- **THEN** a row with non-empty `customer_id`, `invoice_id` not starting with `C`/`c`, integer `quantity > 0`, and `unit_price > 0` is a purchase
- **AND** a row with non-empty `customer_id`, `invoice_id` starting with `C`/`c`, `quantity != 0`, and `unit_price != 0` is a cancellation
- **AND** a row with `quantity == 0` or `unit_price == 0` is neither a purchase nor a cancellation
- **AND** a stream event with empty `customer_id` (`""`) is accepted as `unattributed` and never added to any client state
- **AND** the eight features in `schema.json` order follow exact Decimal half-even formulas: `order_count_90d` (distinct purchase `invoice_id`), `total_amount_90d` (`decimal(20,6)` string), `average_order_amount_90d` (`decimal(20,2)` string, `"0.00"` on zero), `days_since_last_order` (calendar days over all prior purchases, `-1` if none), `distinct_stock_codes_90d` (distinct purchase `stock_code`), `return_rate_90d` (`decimal(10,6)` string distinct cancel / (distinct purchase + distinct cancel), `"0.000000"` on zero), `order_count_30d`, and `total_amount_30d`.

### Requirement: Redis Streams transport, consumer group, and ordered recovery
`stream-worker` SHALL consume JSON payloads from field `payload` in `hw5:events` and `hw5:requests` via consumer group `hw5-workers`, process entries in ascending stream ID order, and reclaim pending entries on restart.

#### Scenario: Consumer group creation before feed and pending recovery
- **WHEN** `stream-worker` starts on a fresh or existing Redis volume
- **THEN** it executes `XGROUP CREATE hw5:events hw5-workers 0 MKSTREAM` and `XGROUP CREATE hw5:requests hw5-workers 0 MKSTREAM`, ignoring `BUSYGROUP` if groups already exist
- **AND** `XINFO GROUPS` reports `hw5-workers` on both streams before ingestion starts, entries added before startup are read from ID `0`, and entries are processed in strictly ascending Redis Stream entry ID order
- **AND** after a restart, unacknowledged entries from a prior consumer are reclaimed via `XAUTOCLAIM` or `XPENDING` + `XCLAIM` before advancing.

### Requirement: Event schema, fixed validation order, identity, and atomicity
Every `hw5:events` entry SHALL be validated in the fixed order schema -> identity -> closing -> accept, normalized for identity comparison, and applied atomically with its entry-ID journal before `XACK`.

#### Scenario: Schema validation and event day extraction
- **WHEN** an `hw5:events` entry payload lacks any of the 9 exact fields (`event_id`, `invoice_id`, `stock_code`, `description`, `quantity` int, `invoice_at` naive `YYYY-MM-DDTHH:MM:SS`, `unit_price` 6-decimal string, `customer_id`, `country`), contains extra fields, or violates field types
- **THEN** it is rejected with terminal outcome `invalid_event`, recorded in the rejections journal, increments `received_total` and `invalid_events`, and is acknowledged.

#### Scenario: Identity checked before closing, conflicts, closed_past, and future events
- **WHEN** a previously accepted `event_id` arrives in a new `XADD` with identical normalized content (strings as-is, `unit_price` equal numerically, `quantity` equal integer, JSON key order ignored), even after `closed_until` has passed its event day
- **THEN** its outcome is `duplicate` (NOT `closed_past`), client state is unchanged, `received_total` and `duplicates` increment by 1, and it is logged in `/stream/rejections`
- **WHEN** a known `event_id` arrives with different normalized content
- **THEN** its outcome is `conflict`, client state is unchanged, and `received_total` and `conflicts` increment by 1
- **WHEN** a new `event_id` has `event_day < closed_until`
- **THEN** its outcome is `closed_past` and `closed_past_rejected` increments by 1
- **WHEN** a new `event_id` has `event_day >= closed_until` (including `event_day > now`)
- **THEN** it is accepted atomically (state + `event_id` + counters + entry-ID journal in one transaction) before `XACK`; future events enter feature windows only once their day falls within a snapshot window.

#### Scenario: Redelivery of the same stream entry ID does not double counters
- **WHEN** a stream entry with the same Redis Stream entry ID is redelivered after a crash occurring after atomic state commit and before `XACK`
- **THEN** `stream-worker` recognizes the entry ID in its terminal-outcome journal and executes `XACK` without re-applying aggregates or incrementing `received_total` or `duplicates`.

### Requirement: Stream counters, status endpoint, and rejections journal
`stream-worker` (`:8083`) SHALL expose `GET /health`, `GET /stream/status`, and `GET /stream/rejections?limit=N` maintaining the exact counter identity and newest-first rejection log.

#### Scenario: Counter conservation and exact /stream/status fields
- **WHEN** `GET /stream/status` is called
- **THEN** it returns `200` JSON containing `now`, `closed_until`, `events_pending`, `requests_pending`, `received_total`, `invalid_events`, `conflicts`, `closed_past_rejected`, `duplicates`, `unattributed`, `attributed_new`, `requests_invalid`, `requests_conflict`, `predictions_written`, `last_event_id`, and `last_request_id` (`"0-0"` on a clean environment)
- **AND** `received_total == invalid_events + conflicts + closed_past_rejected + duplicates + unattributed + attributed_new` always holds.

#### Scenario: Rejections journal ordering and schema
- **WHEN** `GET /stream/rejections?limit=N` is called after rejections or duplicates occur
- **THEN** it returns `200 {"rejections": [...]}` with up to `N` entries ordered newest-first
- **AND** each item contains `id` (Redis Streams entry ID `<ms>-<seq>` lookup-compatible with `XRANGE`), `kind` (`"event"` or `"request"`), `reason` (`invalid_event`, `conflict`, `closed_past`, `duplicate`, or `invalid_request`), and `at` (system UTC ISO-8601).

### Requirement: Educational time, closing bounds, and contiguous watermarks
`stream-worker` SHALL manage educational `now` and `closed_until` via `POST /admin/time`, enforce monotonic bounds, and advance `last_event_id` / `last_request_id` only as contiguous terminal watermarks.

#### Scenario: Initial clock, monotonic bounds, and persistence
- **WHEN** the stack boots on clean volumes
- **THEN** `now` and `closed_until` initialize to `observed_from` from `/input/request.json` and persist across container restarts
- **WHEN** `POST /admin/time` receives `{"now": "<YYYY-MM-DD>", "closed_until": "<YYYY-MM-DD>"}`
- **THEN** it validates that neither date decreases, `closed_until <= now`, and `closed_until <= observed_until` (`now > observed_until` is allowed), returning `200 {"now": "...", "closed_until": "..."}` on success or `400 {"error": {"code": "invalid_request", "message": "..."}}` on violation.

#### Scenario: Contiguous watermark halts behind waiting request
- **WHEN** request entry `ID_1` (`ok`) is waiting for model availability while a later request entry `ID_2` (`no_history`) has already completed and been acknowledged
- **THEN** `last_request_id` remains strictly less than `ID_1` and `requests_pending >= 1`
- **AND** the processing boundary is reached only when `events_pending == 0`, `requests_pending == 0`, and `last_event_id` / `last_request_id` are at least the latest published stream IDs.

### Requirement: Prediction requests, choice fixation, and immutable storage
`hw5:requests` entries SHALL be validated in order schema -> identity -> `as_of == now` (for new `request_id` only), fix features and active model pair once, write immutable results to Postgres `hw5.predictions` before `XACK`, and serve them via `gateway`.

#### Scenario: Request validation order and idempotent replay
- **WHEN** `hw5:requests` receives a payload not matching exact 3 string fields `{"request_id", "client_id", "as_of"}` with `YYYY-MM-DD` date, or a new `request_id` with `as_of != now`
- **THEN** it is rejected with `invalid_request` (`requests_invalid++`), logged to rejections, and acknowledged
- **WHEN** an already accepted or completed `request_id` arrives in a new stream entry with the exact same payload (ignoring key order)
- **THEN** no second prediction is created; the new entry is acknowledged immediately (while an unfinished original entry remains pending and continues with its saved choice even if `now` advances)
- **WHEN** a known `request_id` arrives with a different payload
- **THEN** it is rejected as `conflict` (`requests_conflict++`), leaving saved choice and result unchanged.

#### Scenario: ok vs no_history outcomes and GET /predictions/{request_id}
- **WHEN** a new request has no accepted stream events strictly before `as_of` OR zero accepted purchases in `[as_of - 90d, as_of)`
- **THEN** `model-service` is NOT called and `hw5.predictions` stores `status: "no_history"` with `features`, `model_name`, `model_version`, and `probability` equal to `null`
- **WHEN** the client has at least one accepted purchase in `[as_of - 90d, as_of)`
- **THEN** worker fixes the 8 features at acceptance, fixes `(model_name, model_version)` once upon observing a non-empty active version, invokes `model-service`, and writes `status: "ok"` with `request_id`, `client_id`, `as_of`, `status`, `features`, `model_name`, `model_version`, `probability` (matching independent calculation within `1e-9`), `educational_now`, and `created_at` before `XACK`
- **AND** `gateway` `GET /predictions/{request_id}` returns `200` with the saved immutable JSON when completed, `200 {"request_id": "...", "status": "pending"}` when accepted and unfinished, and `404 {"error": {"code": "prediction_not_found", "message": "..."}}` when unknown.

### Requirement: Single-shot pause checkpoints and SIGKILL recovery
`stream-worker` SHALL expose `POST /admin/pause`, `GET /admin/pause`, and `POST /admin/resume` supporting four single-shot pause points in memory and lossless, duplicate-free recovery after `SIGKILL`.

#### Scenario: Arming pause points, detail object contract, and resume
- **WHEN** `POST /admin/pause` receives `{"point": "after_receive", "kind": "event"|"request"}` or `{"point": "after_state_write"|"after_choice_write"|"after_result_write_before_ack"}`
- **THEN** it returns `200 {"armed": "<point>", "kind": "<kind_or_null>"}` (rejecting missing/invalid `kind` for `after_receive` with `400 invalid_request` and ignoring extra `kind` for other points)
- **WHEN** execution reaches the armed point
- **THEN** `stream-worker` pauses before the next step and `GET /admin/pause` returns `{"armed", "kind", "paused_at": "<UTC ISO-8601>", "detail": {"entry_id": "<ms>-<seq>", "id": "<event_id_or_request_id>"}}` where `detail` is a JSON object containing both string IDs
- **AND** `after_receive` leaves counters/state unchanged with entry in `XPENDING`; `after_state_write` exposes committed event state before `XACK`; `after_choice_write` (for `ok` after active model pair is saved) exposes `pending` before calling `model-service`; `after_result_write_before_ack` exposes the saved prediction in Postgres before `XACK`
- **WHEN** `POST /admin/resume` is called, processing continues once and the checkpoint disarms; after process restart, `armed` and `paused_at` are `null`.

#### Scenario: SIGKILL at any checkpoint recovers cleanly
- **WHEN** `stream-worker` is killed with `SIGKILL` while paused at any of the four checkpoints and restarted on preserved volumes
- **THEN** pending entries are reclaimed and finished to exactly one logical outcome, counters and client aggregates are never doubled, no prediction is lost or duplicated, and `XPENDING` drains to `0`.

### Requirement: Model unavailability resilience and live version switching
Blocking `stream-worker` -> `model-service` SHALL stall only `ok` requests without fake probabilities while other traffic proceeds. `POST /admin/activate` SHALL apply strictly by model-pair fixation time and remain idempotent across restarts.

#### Scenario: Model-service outage stalls ok requests only
- **WHEN** connectivity from `stream-worker` to `model-service` is temporarily blocked
- **THEN** `ok` requests stay pending (no result written, no dummy probability, original entry unacknowledged) while `hw5:events` and `no_history` requests continue completing normally
- **WHEN** connectivity is restored
- **THEN** each waiting `ok` request completes once using its fixed features and model pair and is acknowledged.

#### Scenario: Activation during processing respects choice fixation
- **WHEN** request `r-s2` passes `after_choice_write` with fixed pair `hw4-logistic` v1, then `POST /admin/activate` switches the active version to `hw4-boosting` v1, and `POST /admin/resume` is called
- **THEN** `r-s2` completes using `hw4-logistic` v1 (matching an earlier `r-s1` on the same snapshot/events), any new `r-s3` fixing its pair after activation uses `hw4-boosting` v1, already saved predictions never change, and replaying `POST /admin/activate` with the same `activation_id` returns the same `state_id` and persists across restarts.

### Requirement: Monitoring report, three populations, and input drift
`monitor` (`:8084`) SHALL expose `GET /health` and `GET /monitor/report` separating the three populations and computing half-L1 `order_count_90d` drift with reference freezing at `closed_until >= reference_until`.

#### Scenario: Complete /monitor/report structure and probability histogram
- **WHEN** `GET /monitor/report` is called
- **THEN** it returns `200` JSON with top-level keys `now`, `closed_until`, `input_quality`, `drift`, `predictions`, `stream_health`, `labels`, and `quality`
- **AND** `input_quality` includes `received_total`, `invalid_events`, `conflicts`, `closed_past_rejected`, `duplicates`, `unattributed`, `attributed_new`, `requests_invalid`, `requests_conflict`, `non_purchase_rows`, `cancellations` (`cancellations` and `non_purchase_rows` are disjoint subsets of `attributed_new`), and `since_last_advance` (`received`, `invalid_events`)
- **AND** `stream_health` includes `events_pending`, `requests_pending`, and `oldest_pending_idle_seconds` (`0` when no pending entries exist)
- **AND** `predictions` includes `total`, `ok`, `no_history`, and `by_version[model_name][model_version]` with `count`, `mean_probability`, and 5-element integer `histogram` over `[0, 0.2)`, `[0.2, 0.4)`, `[0.4, 0.6)`, `[0.6, 0.8)`, `[0.8, 1.0]` (`{}` when no `ok` predictions exist).

#### Scenario: Three distinct populations and drift freezing rules
- **WHEN** drift is computed over `order_count_90d` across 5 ordered bins `[0]`, `[1]`, `[2–3]`, `[4–7]`, `[8+]`
- **THEN** drift population includes every client with at least one accepted attributed event strictly before the target date (including cancellation-only, non-purchase-only, and stale-purchase clients in bin `[0]`)
- **AND** `drift` contains `status`, `statistic`, `threshold` (`0.2`), `min_observations` (`200`), `reference` (`from`, `until`, `n`, `bins` as a 5-element float proportion array, `frozen`), and `current` (`n`, `bins` as a 5-element float proportion array)
- **AND** `drift.reference` uses accepted events with `event_day < reference_until` (`from`/`until` from `request.json` `reference_from`/`reference_until`), and `drift.current` uses accepted events at `now`
- **AND** `drift.statistic` is `0.5 * sum(|p_i - q_i|)` (`null` if either `n == 0`, computed even when `0 < n < 200`, matching within `1e-9`)
- **AND** while `closed_until < reference_until`, `frozen` is `false`, `status` is only `"ok"` or `"insufficient_data"`, and no `drift` alert is created
- **WHEN** `closed_until >= reference_until`
- **THEN** `frozen` is `true`, `status` is `"drift"` iff `statistic >= 0.20` and both `n >= 200`, `"insufficient_data"` if either `n < 200`, otherwise `"ok"`.

### Requirement: Dual-condition mature labels and cumulative quality metrics
For each saved `ok` prediction at `as_of = t`, label maturity SHALL require BOTH `now >= t + 30d` and `closed_until >= t + 30d`, and `quality.by_version` SHALL include only model versions with at least one matured observation.

#### Scenario: Immature predictions excluded until both horizon and closing pass
- **WHEN** saved `ok` predictions have `as_of = 2011-01-30` (30-day horizon `[2011-01-30, 2011-03-01)`) and `now = 2011-03-01`, `closed_until = 2011-02-15`
- **THEN** `labels.matured == 0`, `labels.immature == 3`, and `quality.by_version == {}` (no version entry with `n == 0` is emitted and no prediction is zero-labeled early)
- **WHEN** `closed_until` advances to `2011-03-01`
- **THEN** all 3 mature: a purchase on `2011-01-30` (`t`) yields label `1`, a purchase on `2011-03-01` (`t + 30d`) yields label `0`, and `quality.by_version[model_name][model_version]` reports `n`, `log_loss` (probabilities clipped to `[1e-12, 1 - 1e-12]`), `roc_auc` (0.5 weight for ties), and `status: "ok"` within `1e-9`
- **AND** a version with `n > 0` matured observations belonging to only one class reports `status: "not_assessed"`, `log_loss: null`, `roc_auc: null`, while requests with `t + 30d > observed_until` remain immature.

### Requirement: Persistent alerts, evaluation order, and idempotent ack
Alerts SHALL persist in Postgres `hw5.alerts`, be exposed via `GET /monitor/alerts` (newest-first) and `POST /monitor/alerts/{id}/ack`, enforce exact evaluation order on time advance, and avoid duplicate open alerts per `kind`.

#### Scenario: Four alert kinds, thresholds, and time-advance order
- **WHEN** `POST /admin/time` successfully changes `now` or `closed_until`
- **THEN** `stream-worker` executes in strict order before returning `200`: (1) evaluate closing `since_last_advance` window on `hw5:events` opening `input_quality` (`warning`) if `received >= 20` and `invalid_events / received >= 0.05`; (2) reset `since_last_advance` counters to `0`; (3) apply new `now` and `closed_until`; (4) evaluate `drift` (`critical`: `frozen == true`, `statistic >= 0.20`, both `n >= 200`), `event_conflict` (`warning`: `conflicts + requests_conflict` > counter saved on last `event_conflict` alert), and `stream_lag` (`warning`: max `oldest_pending_idle_seconds >= 120`)
- **AND** calling `POST /admin/time` with unchanged dates does NOT reset the window, and `GET /monitor/report` never opens `input_quality` (while still evaluating `drift`, `event_conflict`, and `stream_lag`)
- **AND** while an alert of a given `kind` has `status: "open"`, no second alert of that `kind` is created.

#### Scenario: Alert object schema, idempotent ack, and post-ack reopening
- **WHEN** `GET /monitor/alerts` is called
- **THEN** it returns newest-first alert objects containing `id`, `kind`, `severity`, `reason` (fixed at open), `opened_at` (UTC ISO-8601), `status` (`open`|`acknowledged`), and `acked_at` (`null` while open)
- **WHEN** `POST /monitor/alerts/{id}/ack` is called on a valid alert
- **THEN** it returns `200` with the full alert object having `status: "acknowledged"` and non-null `acked_at`; replaying ack returns the exact same `acked_at` and never reverts to `open`; an unknown `id` returns `404 {"error": {"code": "alert_not_found", "message": "..."}}`
- **AND** after ack, a subsequent evaluation opens a new alert with a new `id` if the condition still holds (for `event_conflict`, at most one new alert if `conflicts + requests_conflict` grew past the previous alert's saved counter).

### Requirement: Operational runbook and error envelope compatibility
The project SHALL include `hw5/runbook.md` with operator-ready sections and preserve the unified JSON error envelope `{"error": {"code": "...", "message": "..."}}` across all services.

#### Scenario: Runbook structure and operational accuracy
- **WHEN** `hw5/runbook.md` is inspected
- **THEN** it contains sections titled «Алерты», «Реакция», and «Эскалация» describing all four alert kinds, diagnostic commands, remediation steps, and escalation criteria
- **AND** it explicitly states that `drift` indicates a shift in feature proportions rather than proven model quality degradation (which is evaluated separately on mature labels).

#### Scenario: Unified error codes across HW4 and HW5 endpoints
- **WHEN** any error occurs on `gateway`, `feature-service`, `model-service`, `stream-worker`, or `monitor`
- **THEN** the response uses `{"error": {"code": "...", "message": "..."}}` with `invalid_request` (`400`), `client_not_found` (`404`), `feature_not_found` (`404`), `model_not_found` (`404`), `prediction_not_found` (`404`), `alert_not_found` (`404`), `incompatible_model` (`409`), `features_unavailable` (`503`), `model_unavailable` (`503`), or `not_ready` (`503`).
