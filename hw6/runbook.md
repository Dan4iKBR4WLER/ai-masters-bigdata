# HW6 operations runbook

Read `GET /monitor/alerts`, `GET /monitor/report`, and `GET /model` together.
Compare the active and previous model pairs by both model name and version.
Use the effective policy from the run's request. The **priority order** is
`stream_lag`, then `input_quality` and `event_conflict`, then `quality`
and `drift`. Resolve a blocked stream before diagnosing incomplete data.
Resolve input incidents before changing a model based on the affected
labels. Several alerts can describe the same incident.

## Hold and alert records

For `hold`, keep the active version and confirm the pair in `GET /model`.
Record the reason, the fields to watch and the next checkpoint. Use
`POST /monitor/alerts/{id}/ack` for each alert under review. This records
receipt only; the incident remains open. Repeat `GET /monitor/report` at
the checkpoint and end the hold only on the evidence specified below.
If the condition is true again after `ack`, expect a new alert of the
same kind with a new ID. For `stream_lag`, defer this bookkeeping until
the checks for the affected queues pass.

| Alert | Signal | Diagnosis | First check | Action | Observable result |
|---|---|---|---|---|---|
| input_quality | POST /admin/time closed a window with received >= 20 and invalid_events / received >= 5%. | Data: schema rejection proves events were excluded from demand, so features and labels may understate trips. Model: this does not prove a regression. Service: a backlog can delay closure but cannot explain schema errors. | GET /stream/rejections?kind=event&reason=invalid_event: match rejected IDs to source records. In GET /monitor/report check input_quality.since_last_advance.received and invalid_events, conflicts, labels.immature and stream_health.events_pending. Rising pending with closed_until falling behind now means investigate stream_lag first. | Hold the current model; no retrain or rollback. Escalate to the producer to repair the schema and resend corrected events with the same event_id before closure. | Repeat GET /monitor/report: invalid_events near zero on new traffic, closed_until catches up to now and labels mature. After the data is fixed, if active-version MAE still exceeds quality_threshold with n >= min_matured, follow the model branch in quality. A new bad window can reopen the alert. |

## stream_lag

**Signal.** `stream_health.oldest_pending_idle_seconds >= 120` proves at
least one pending record has waited that long. This does not prove a
forecast accuracy problem or a data defect.

**Diagnosis and first check.** Read `GET /monitor/report` and compare
`stream_health.events_pending` and `requests_pending`. Check
`GET /admin/pause` for `paused_at` and `detail`. A stalled event cursor in
`GET /stream/status` plus rising `events_pending` indicates a worker-side
problem, particularly if `closed_until` trails `now`. With
`events_pending = 0` and stalled requests, inspect `GET /model` for
`failure_streak` and `last_rollback`. A zero streak can accompany a
blocked connection or a deliberate pause. A rising streak means calls are
failing. At `rollback_failures`, check for automatic rollback if armed;
retries of one failed job count only once. Identify the pinned pair from
worker or pause logs. Look up its address in `GET /model/components`,
check that it responds from inside the stack and inspect the component logs.

**Action and result.** For a deliberate pause, coordinate release through
`POST /admin/resume`. For an event backlog, restore the events handler
listed in `manifest.handler_services` (`worker`). Inspect Compose logs
and restart that service on its existing volumes if it stopped or hung.
For a prediction backlog with a nonresponsive port, restore the model
component. Remove the failed network rule or restart `model-host` with
the same mounted bundles, then look up its current address. If failures
continue and a previous version responds, a manual rollback can protect
new requests while the pinned version is being restored. Do not retrain.

Check `GET /stream/status` and `GET /monitor/report` for each affected stream:

- Events: `last_event_id` advances through the backlog, `events_pending = 0`
  and `closed_until` catches up to `now` after time advances.
- Requests: `last_request_id` advances through the backlog, `requests_pending = 0`
  and `GET /forecasts/{request_id}` returns the pinned result.

Require `stream_health.oldest_pending_idle_seconds < 120` before recording
receipt. If a queue remains stalled, escalate with its cursor and logs.

## input_quality

**Signal.** An open `input_quality` alert means a successful
`POST /admin/time` closed an observation window with at least 20 received
events and at least 5% invalid events. This
proves those records were excluded from the corresponding demand
aggregates. It does not prove the model is inaccurate given complete
inputs. The confirmed fault is in the event data. Diagnose service delays separately from schema rejection.

**Diagnosis and first check.** Open
`GET /stream/rejections?kind=event&reason=invalid_event`. Use the rejection
ID to correlate the source record and identify the failing fields and
affected days. Check `GET /monitor/report` for
`input_quality.since_last_advance.received`, `invalid_events`, rising
`conflicts`, and `labels.immature`. Current window counters reset at
advance, so use the alert's reason and rejection IDs to diagnose the
closed window. Compare `closed_until` to `now`. Handle `stream_lag` first
if the stream is stalled.

**Action and result.** Choose `hold`: do not retrain (`POST /admin/retrain`)
or roll back (`POST /admin/rollback`) on this signal. The producer repairs the
schema and resends corrected events with the same event IDs for days still
open. For closed days, escalate the loss with the IDs and affected weeks.
On new traffic, repeat `GET /monitor/report` to confirm
`invalid_events` is near zero, `closed_until` catches up to `now` and labels
mature. Once the data is fixed and more labels have matured, reassess MAE in the
`quality` branch. A new qualifying window may open a fresh alert.

## event_conflict

**Signal.** The cursor `conflicts + requests_conflict` advanced. This proves
new entries contradict accepted identities and were rejected. It does not
prove a demand shift or a model regression. The data source may reuse
identities. Check service health separately if closure has stalled.

**Diagnosis and first check.** Use `GET /stream/rejections?reason=conflict`
and inspect `detail`. An `event_id` or `request_id` conflict identifies
a reused key with a different payload. A `daily_pair` conflict identifies
disagreement with the first accepted zone-day count, even under a new ID.
Compare the counters in consecutive `GET /stream/status` responses and
check closure in `GET /monitor/report`. Handle `stream_lag` first if present.

**Action and result.** Hold and escalate the conflict to the producer.
Repair identifier reuse for genuinely distinct records. Reconcile
`daily_pair` corrections upstream, because an accepted daily count is
immutable in this run. End the hold when repeated `GET /stream/status` and
`GET /monitor/report` show both counters stable on new traffic and closure caught up. Resume the
quality diagnosis after the producer stabilizes. Any later increase can
open a new alert.

## quality

**Signal.** `quality.by_version.<model_name>.<version>.status = degraded`
means that sufficient eligible mature forecasts for the active version
have accumulated and their MAE exceeds `quality_threshold`. This proves
large measured error against the stored facts. It does not prove
whether data, service, or model caused it or whether training will help.

**Diagnosis and first check.** In `GET /monitor/report`, read the active
pair's `n` and `mae`, compare them to `min_matured` and
`quality_threshold`, and check the report's `closed_until` and `now`.
Check `input_quality.since_last_advance.invalid_events` against `received`
on new traffic. Look for an invalid share below 5%, stable conflict counters,
`closed_until = now` and both pending counts at zero in `stream_health`.
Check `labels.immature`. An empty window does not establish clean inputs:
inspect earlier alert reasons and rejections. For unresolved incidents,
hold or restore the affected service as described above. If quality is
`not_assessed`, `insufficient_data` or `n < min_matured`, hold until enough
clean labels mature. At that point keep the active version if MAE is in
range; otherwise use the release history below.

**Action and result.** With clean inputs and `n >= min_matured` and
`mae > quality_threshold`, inspect `model_name`, `model_version` and
`failure_streak` in `GET /model`. If
`last_evaluation.decision = admit` for the deployed version and
`previous_version` has enough mature labels and MAE within policy, verify
that previous component responds at its address in
`GET /model/components`. Then issue `POST /admin/rollback` with a reason
and a fresh rollback ID. If the previous component is down, restore it
before rolling back. If `previous_version` and `last_evaluation` are both
null, use `POST /admin/retrain` unless `retrain_enabled` is false (default:
true). If disabled, hold and escalate the policy constraint. After a `reject`
on the same data, hold and escalate the reported reason to the model
owner. For other ambiguous release histories, hold while the owner
checks the evaluation and online evidence.

A successful rollback changes the pair and `state_id` in `GET /model`
and records `last_rollback.kind = manual`. Confirm a new request serves
from the restored version and earlier pinned jobs keep their assignment.
Watch new mature labels in `GET /monitor/report` for recovery. A
`409 no_previous_version` means the target needs to be rechecked before
any release action. If the restored model remains degraded, escalate with
the new cohort's `n` and MAE.

A successful training attempt produces `run_id` with an MLflow run and
`GET /model` shows `last_evaluation.decision` and its `evaluation_id`
after evaluation. On `admit`, use `POST /admin/activate` with that ID and
confirm the new pair in `GET /model`, then track its MAE as labels mature.
On `reject`, hold on the existing version and escalate using the reason
and validation scores. For training or evaluation errors, investigate
logs and MLflow before retrying on repaired inputs. After a rejection,
do not retrain on unchanged data. Reassess when new clean labels mature:
keep the active pair if its MAE is within policy at `n >= min_matured`;
otherwise review the new evidence with the model owner before retrying.

## drift

**Signal.** `drift.status = drift`, `reference.frozen = true`, both sample
counts at least 200, closed current-window weeks, and
`drift.statistic >= 0.20` show that the shares of actual demand across
slices differ from the frozen reference. This does not prove loss of
accuracy or justify a version change.

**Diagnosis and first check.** Read `GET /monitor/report`. Check whether
`quality.by_version` for the active pair has `n >= min_matured` and
`mae > quality_threshold`. Check `input_quality.since_last_advance.invalid_events`
against `received` on new traffic (below 5%), stable conflicts, `closed_until = now`
and zero pending counts in `stream_health`. If the window is empty, check
rejections and the next nonempty window before declaring inputs clean.
Clean data can shift with healthy model performance and a healthy service.

**Action and result.** If the active score is in range, `not_assessed`, or
`insufficient_data`, hold. Repeat `GET /monitor/report` as labels mature.
With clean inputs, end the hold when the active pair has `n >= min_matured`:
keep that version if `mae <= quality_threshold`; otherwise follow `quality`.
If inputs or streams are unhealthy, use the earlier
priority branches. When measurements show degraded MAE with clean inputs,
follow the `quality` branch. Use `last_evaluation` and
`previous_version` to choose between retrain, rollback, and hold with
escalation. A persisting distribution change can open a fresh drift
alert even when the version remains healthy.
