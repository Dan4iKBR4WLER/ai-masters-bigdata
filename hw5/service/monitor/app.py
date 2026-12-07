from __future__ import annotations

import math
import os
import uuid
from datetime import date, datetime, timedelta, timezone
from typing import Any

import psycopg2
import redis
from fastapi import FastAPI
from fastapi.responses import JSONResponse

POSTGRES_DSN = os.environ.get("POSTGRES_DSN", "postgresql://airflow:airflow@postgres:5432/airflow")
REDIS_URL = os.environ.get("REDIS_URL", "redis://redis:6379/0")

EVENTS_STREAM = "hw5:events"
REQUESTS_STREAM = "hw5:requests"
CONSUMER_GROUP = "hw5-workers"

DRIFT_THRESHOLD = 0.20
MIN_OBSERVATIONS = 200
LAG_THRESHOLD_SEC = 120.0


def _err(status_code: int, code: str, message: str) -> JSONResponse:
    return JSONResponse(status_code=status_code, content={"error": {"code": code, "message": message}})


def _get_conn():
    return psycopg2.connect(POSTGRES_DSN)


def _get_redis() -> redis.Redis:
    return redis.Redis.from_url(REDIS_URL, decode_responses=True)


def _fmt_ts(ts: Any) -> str | None:
    if ts is None:
        return None
    if isinstance(ts, datetime):
        return ts.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    return str(ts)


def _stream_health(r: redis.Redis) -> dict[str, Any]:
    counts: dict[str, int] = {EVENTS_STREAM: 0, REQUESTS_STREAM: 0}
    max_idle_ms = 0
    for stream in (EVENTS_STREAM, REQUESTS_STREAM):
        try:
            summary = r.xpending(stream, CONSUMER_GROUP)
            cnt = int(summary["pending"]) if isinstance(summary, dict) else int(summary[0])
            counts[stream] = cnt
            if cnt > 0:
                items = r.xpending_range(stream, CONSUMER_GROUP, "-", "+", min(cnt + 10, 10000))
                for it in items:
                    idle = int(it.get("time_since_delivered", 0))
                    if idle > max_idle_ms:
                        max_idle_ms = idle
        except Exception:
            counts[stream] = 0
    return {
        "events_pending": counts[EVENTS_STREAM],
        "requests_pending": counts[REQUESTS_STREAM],
        "oldest_pending_idle_seconds": max_idle_ms / 1000.0 if max_idle_ms > 0 else 0,
    }


def _compute_drift_period(cur, target_date: date) -> tuple[int, list[float]]:
    win_start = target_date - timedelta(days=90)
    cur.execute(
        """
        WITH pop AS (
            SELECT DISTINCT customer_id
            FROM hw5.events
            WHERE is_attributed = TRUE AND invoice_day < %s
        ),
        orders AS (
            SELECT customer_id, COUNT(DISTINCT invoice_id) AS cnt
            FROM hw5.events
            WHERE is_attributed = TRUE
              AND row_kind = 'purchase'
              AND invoice_day >= %s
              AND invoice_day < %s
            GROUP BY customer_id
        )
        SELECT COALESCE(o.cnt, 0)
        FROM pop p
        LEFT JOIN orders o ON p.customer_id = o.customer_id;
        """,
        (target_date, win_start, target_date),
    )
    rows = cur.fetchall()
    n = len(rows)
    if n == 0:
        return 0, [0.0, 0.0, 0.0, 0.0, 0.0]
    counts = [0, 0, 0, 0, 0]
    for (c,) in rows:
        ci = int(c)
        if ci == 0:
            counts[0] += 1
        elif ci == 1:
            counts[1] += 1
        elif ci <= 3:
            counts[2] += 1
        elif ci <= 7:
            counts[3] += 1
        else:
            counts[4] += 1
    return n, [c / n for c in counts]


def _compute_drift(cur, now_d: date, closed_d: date, ref_from: date, ref_until: date) -> dict[str, Any]:
    frozen = closed_d >= ref_until
    ref_n, ref_bins = _compute_drift_period(cur, ref_until)
    cur_n, cur_bins = _compute_drift_period(cur, now_d)

    if ref_n == 0 or cur_n == 0:
        stat: float | None = None
    else:
        stat = 0.5 * sum(abs(p - q) for p, q in zip(ref_bins, cur_bins))

    if ref_n < MIN_OBSERVATIONS or cur_n < MIN_OBSERVATIONS:
        status = "insufficient_data"
    elif frozen and stat is not None and stat >= DRIFT_THRESHOLD:
        status = "drift"
    else:
        status = "ok"

    return {
        "status": status,
        "statistic": stat,
        "threshold": DRIFT_THRESHOLD,
        "min_observations": MIN_OBSERVATIONS,
        "reference": {
            "from": ref_from.isoformat(),
            "until": ref_until.isoformat(),
            "n": ref_n,
            "bins": ref_bins,
            "frozen": frozen,
        },
        "current": {
            "n": cur_n,
            "bins": cur_bins,
        },
    }


def _compute_predictions_and_quality(cur, now_d: date, closed_d: date) -> tuple[dict[str, Any], dict[str, int], dict[str, Any]]:
    cur.execute(
        """
        SELECT request_id, client_id, as_of, status, model_name, model_version, probability
        FROM hw5.predictions;
        """
    )
    preds = cur.fetchall()

    total = len(preds)
    ok_cnt = 0
    no_hist_cnt = 0
    ver_probs: dict[tuple[str, str], list[float]] = {}
    matured_by_ver: dict[tuple[str, str], list[tuple[int, float]]] = {}
    matured_cnt = 0
    immature_cnt = 0

    for req_id, cid, as_of_d, status, m_name, m_ver, prob in preds:
        if status == "no_history":
            no_hist_cnt += 1
            continue
        ok_cnt += 1
        key = (str(m_name), str(m_ver))
        p_val = float(prob)
        ver_probs.setdefault(key, []).append(p_val)
        matured_by_ver.setdefault(key, [])

        horizon_end = as_of_d + timedelta(days=30)
        if now_d >= horizon_end and closed_d >= horizon_end:
            matured_cnt += 1
            cur.execute(
                """
                SELECT 1
                FROM hw5.events
                WHERE customer_id = %s
                  AND is_attributed = TRUE
                  AND row_kind = 'purchase'
                  AND invoice_day >= %s
                  AND invoice_day < %s
                LIMIT 1;
                """,
                (cid, as_of_d, horizon_end),
            )
            label = 1 if cur.fetchone() is not None else 0
            matured_by_ver[key].append((label, p_val))
        else:
            immature_cnt += 1

    pred_by_ver: dict[str, dict[str, Any]] = {}
    for (m_name, m_ver), probs in sorted(ver_probs.items()):
        hist = [0, 0, 0, 0, 0]
        for p in probs:
            if p < 0.2:
                hist[0] += 1
            elif p < 0.4:
                hist[1] += 1
            elif p < 0.6:
                hist[2] += 1
            elif p < 0.8:
                hist[3] += 1
            else:
                hist[4] += 1
        pred_by_ver.setdefault(m_name, {})[m_ver] = {
            "count": len(probs),
            "mean_probability": sum(probs) / len(probs),
            "histogram": hist,
        }

    qual_by_ver: dict[str, dict[str, Any]] = {}
    for (m_name, m_ver), items in sorted(matured_by_ver.items()):
        n = len(items)
        pos = [p for y, p in items if y == 1]
        neg = [p for y, p in items if y == 0]
        if n == 0 or not pos or not neg:
            qual_by_ver.setdefault(m_name, {})[m_ver] = {
                "n": n,
                "log_loss": None,
                "roc_auc": None,
                "status": "not_assessed",
            }
        else:
            eps = 1e-12
            ll_sum = 0.0
            for y, p in items:
                pc = min(max(p, eps), 1.0 - eps)
                ll_sum += -(y * math.log(pc) + (1 - y) * math.log(1.0 - pc))
            ll = ll_sum / n
            wins = 0.0
            for pp in pos:
                for np_val in neg:
                    if pp > np_val:
                        wins += 1.0
                    elif pp == np_val:
                        wins += 0.5
            auc = wins / (len(pos) * len(neg))
            qual_by_ver.setdefault(m_name, {})[m_ver] = {
                "n": n,
                "log_loss": ll,
                "roc_auc": auc,
                "status": "ok",
            }

    predictions_obj = {
        "total": total,
        "ok": ok_cnt,
        "no_history": no_hist_cnt,
        "by_version": pred_by_ver,
    }
    labels_obj = {"matured": matured_cnt, "immature": immature_cnt}
    quality_obj = {"by_version": qual_by_ver}
    return predictions_obj, labels_obj, quality_obj


def _maybe_open_alert(cur, kind: str, severity: str, reason: str) -> None:
    cur.execute("SELECT 1 FROM hw5.alerts WHERE kind = %s AND status = 'open' LIMIT 1;", (kind,))
    if cur.fetchone():
        return
    alert_id = f"{kind}-{uuid.uuid4().hex[:12]}"
    cur.execute(
        """
        INSERT INTO hw5.alerts (id, kind, severity, reason, opened_at, status, acked_at)
        VALUES (%s, %s, %s, %s, %s, 'open', NULL);
        """,
        (alert_id, kind, severity, reason, datetime.now(timezone.utc)),
    )


def _evaluate_runtime_alerts(cur, drift: dict[str, Any], health: dict[str, Any], total_conflicts: int, cursor_val: int) -> None:
    if (
        drift["reference"]["frozen"]
        and drift["reference"]["n"] >= MIN_OBSERVATIONS
        and drift["current"]["n"] >= MIN_OBSERVATIONS
        and drift["statistic"] is not None
        and drift["statistic"] >= DRIFT_THRESHOLD
    ):
        _maybe_open_alert(
            cur,
            "drift",
            "critical",
            f"half_l1={drift['statistic']:.6f}>={DRIFT_THRESHOLD:.2f}",
        )

    if total_conflicts > cursor_val:
        cur.execute("SELECT 1 FROM hw5.alerts WHERE kind = 'event_conflict' AND status = 'open' LIMIT 1;")
        if cur.fetchone() is None:
            _maybe_open_alert(
                cur,
                "event_conflict",
                "warning",
                f"conflicts={total_conflicts}>{cursor_val}",
            )
            cur.execute("UPDATE hw5.meta SET conflict_alert_cursor = %s WHERE id = 1;", (total_conflicts,))

    lag = float(health["oldest_pending_idle_seconds"])
    if lag >= LAG_THRESHOLD_SEC:
        _maybe_open_alert(
            cur,
            "stream_lag",
            "warning",
            f"oldest_pending_idle_seconds={lag:.1f}>={LAG_THRESHOLD_SEC:.0f}",
        )


app = FastAPI(title="hw5-monitor")


@app.get("/health")
def health():
    try:
        r = _get_redis()
        r.ping()
        conn = _get_conn()
        conn.close()
        return {"status": "ok"}
    except Exception as exc:
        return _err(503, "not_ready", str(exc))


@app.post("/internal/eval_input_quality")
def eval_input_quality():
    conn = _get_conn()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("SELECT window_received, window_invalid_events FROM hw5.meta WHERE id = 1 FOR UPDATE;")
                w_rec, w_inv = cur.fetchone()
                w_rec = int(w_rec)
                w_inv = int(w_inv)
                if w_rec >= 20 and w_inv * 20 >= w_rec:
                    rate = w_inv / w_rec
                    _maybe_open_alert(
                        cur,
                        "input_quality",
                        "warning",
                        f"invalid_rate={rate:.4f}>=0.05 ({w_inv}/{w_rec})",
                    )
    finally:
        conn.close()
    return {"status": "ok"}


@app.post("/internal/eval_alerts")
def eval_alerts():
    r = _get_redis()
    s_health = _stream_health(r)
    conn = _get_conn()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT now_date, closed_until, reference_from, reference_until,
                           conflicts, requests_conflict, conflict_alert_cursor
                    FROM hw5.meta
                    WHERE id = 1
                    FOR UPDATE;
                    """
                )
                now_d, closed_d, ref_from, ref_until, ev_conf, req_conf, cursor_val = cur.fetchone()
                drift = _compute_drift(cur, now_d, closed_d, ref_from, ref_until)
                _evaluate_runtime_alerts(cur, drift, s_health, int(ev_conf) + int(req_conf), int(cursor_val))
    finally:
        conn.close()
    return {"status": "ok"}


@app.get("/monitor/report")
def monitor_report():
    r = _get_redis()
    s_health = _stream_health(r)
    conn = _get_conn()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT now_date, closed_until, reference_from, reference_until,
                           received_total, invalid_events, conflicts, closed_past_rejected,
                           duplicates, unattributed, attributed_new, non_purchase_rows,
                           cancellations, window_received, window_invalid_events,
                           requests_conflict, conflict_alert_cursor
                    FROM hw5.meta
                    WHERE id = 1
                    FOR UPDATE;
                    """
                )
                row = cur.fetchone()
                now_d, closed_d, ref_from, ref_until = row[0], row[1], row[2], row[3]
                drift = _compute_drift(cur, now_d, closed_d, ref_from, ref_until)
                total_conflicts = int(row[6]) + int(row[15])
                _evaluate_runtime_alerts(cur, drift, s_health, total_conflicts, int(row[16]))
                predictions_obj, labels_obj, quality_obj = _compute_predictions_and_quality(cur, now_d, closed_d)
    finally:
        conn.close()

    return {
        "now": now_d.isoformat(),
        "closed_until": closed_d.isoformat(),
        "input_quality": {
            "received_total": int(row[4]),
            "invalid_events": int(row[5]),
            "conflicts": int(row[6]),
            "closed_past_rejected": int(row[7]),
            "duplicates": int(row[8]),
            "unattributed": int(row[9]),
            "attributed_new": int(row[10]),
            "non_purchase_rows": int(row[11]),
            "cancellations": int(row[12]),
            "since_last_advance": {
                "received": int(row[13]),
                "invalid_events": int(row[14]),
            },
        },
        "drift": drift,
        "predictions": predictions_obj,
        "stream_health": s_health,
        "labels": labels_obj,
        "quality": quality_obj,
    }


@app.get("/monitor/alerts")
def list_alerts():
    conn = _get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, kind, severity, reason, opened_at, status, acked_at
                FROM hw5.alerts
                ORDER BY seq DESC;
                """
            )
            rows = cur.fetchall()
    finally:
        conn.close()

    alerts = [
        {
            "id": str(r[0]),
            "kind": str(r[1]),
            "severity": str(r[2]),
            "reason": str(r[3]),
            "opened_at": _fmt_ts(r[4]),
            "status": str(r[5]),
            "acked_at": _fmt_ts(r[6]),
        }
        for r in rows
    ]
    return {"alerts": alerts}


@app.post("/monitor/alerts/{alert_id}/ack")
def ack_alert(alert_id: str):
    conn = _get_conn()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT id, kind, severity, reason, opened_at, status, acked_at
                    FROM hw5.alerts
                    WHERE id = %s
                    FOR UPDATE;
                    """,
                    (alert_id,),
                )
                row = cur.fetchone()
                if not row:
                    return _err(404, "alert_not_found", f"Alert {alert_id} not found")
                if row[5] != "acknowledged":
                    acked_ts = datetime.now(timezone.utc)
                    cur.execute(
                        "UPDATE hw5.alerts SET status = 'acknowledged', acked_at = %s WHERE id = %s;",
                        (acked_ts, alert_id),
                    )
                    status_val = "acknowledged"
                else:
                    acked_ts = row[6]
                    status_val = row[5]
    finally:
        conn.close()

    return {
        "id": str(row[0]),
        "kind": str(row[1]),
        "severity": str(row[2]),
        "reason": str(row[3]),
        "opened_at": _fmt_ts(row[4]),
        "status": str(status_val),
        "acked_at": _fmt_ts(acked_ts),
    }
