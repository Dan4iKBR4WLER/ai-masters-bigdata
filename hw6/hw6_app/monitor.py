from __future__ import annotations

import json
import math
import os
import urllib.parse
import uuid
from collections import defaultdict
from datetime import date, timedelta
from typing import Any

from hw6_app.common import (
    ALERT_KINDS,
    CONSUMER_GROUP,
    EVENTS_STREAM,
    REQUESTS_STREAM,
    JsonHandlerBase,
    drift_bin_index,
    ensure_schema,
    forecast_hist_index,
    full_weeks_in,
    get_db_conn,
    get_redis_client,
    load_policy,
    load_request_config,
    load_slices,
    run_http_server,
    utc_now_iso,
)


def _get_stream_health(r: Any) -> dict[str, Any]:
    events_pending = 0
    requests_pending = 0
    max_idle_ms = 0
    for stream_name, is_events in ((EVENTS_STREAM, True), (REQUESTS_STREAM, False)):
        try:
            summary = r.xpending(stream_name, CONSUMER_GROUP)
            cnt = int(summary["pending"]) if isinstance(summary, dict) else int(summary[0])
            if is_events:
                events_pending = cnt
            else:
                requests_pending = cnt
            if cnt > 0:
                entries = r.xpending_range(stream_name, CONSUMER_GROUP, min="-", max="+", count=min(cnt, 1000))
                for item in entries:
                    idle = int(item.get("time_since_delivered", 0))
                    if idle > max_idle_ms:
                        max_idle_ms = idle
        except Exception:
            pass
    return {
        "events_pending": events_pending,
        "requests_pending": requests_pending,
        "oldest_pending_idle_seconds": round(max_idle_ms / 1000.0, 3) if max_idle_ms > 0 else 0,
    }


def _weekly_demand_map(cur) -> dict[tuple[str, str], int]:
    cur.execute(
        """
        SELECT slice_name, week_start, COALESCE(SUM(trip_count), 0)
        FROM hw6_daily_zone
        GROUP BY slice_name, week_start
        """
    )
    out: dict[tuple[str, str], int] = {}
    for s, w, total in cur.fetchall():
        out[(s, w)] = int(total)
    return out


def _bins_for_weeks(
    weeks: list[date],
    slices_order: list[str],
    demand_map: dict[tuple[str, str], int],
) -> tuple[int, list[float]]:
    n = len(weeks) * len(slices_order)
    if n == 0:
        return 0, [0.0, 0.0, 0.0, 0.0, 0.0]
    counts = [0, 0, 0, 0, 0]
    for w in weeks:
        ws = w.isoformat()
        for s in slices_order:
            d = demand_map.get((s, ws), 0)
            counts[drift_bin_index(d)] += 1
    return n, [c / n for c in counts]


def compute_report_and_alerts(
    conn,
    r: Any,
    close_window: bool = False,
    window_received: int = 0,
    window_invalid: int = 0,
) -> dict[str, Any]:
    req_cfg = load_request_config()
    policy = load_policy()
    slices_order, _, _ = load_slices()
    obs_from = date.fromisoformat(req_cfg["observed_from"])
    eval_from = date.fromisoformat(req_cfg.get("eval_from", req_cfg["observed_from"]))
    ref_until = date.fromisoformat(req_cfg["reference_until"])
    ref_from = ref_until - timedelta(days=90)

    cur = conn.cursor()
    cur.execute("SELECT pg_advisory_xact_lock(606061)")
    cur.execute(
        """
        SELECT now_date, closed_until,
               received_total, invalid_events, conflicts, closed_past_rejected,
               duplicates, attributed_new, requests_invalid, requests_conflict,
               since_received, since_invalid,
               active_model_name, active_model_version,
               drift_ref_frozen, drift_ref_json
        FROM hw6_state WHERE id = 1
        """
    )
    row = cur.fetchone()
    (
        now_str,
        closed_str,
        received_total,
        invalid_events,
        conflicts,
        closed_past_rejected,
        duplicates,
        attributed_new,
        requests_invalid,
        requests_conflict,
        since_received,
        since_invalid,
        active_model_name,
        active_model_version,
        drift_ref_frozen,
        drift_ref_json,
    ) = row

    now_d = date.fromisoformat(now_str)
    closed_d = date.fromisoformat(closed_str)
    demand_map = _weekly_demand_map(cur)

    # Drift reference (freeze once closed_until >= reference_until)
    ref_weeks = full_weeks_in(ref_from, ref_until, obs_from)
    if drift_ref_frozen and drift_ref_json:
        ref_obj = json.loads(drift_ref_json)
        ref_n = int(ref_obj["n"])
        ref_bins = [float(x) for x in ref_obj["bins"]]
        frozen = True
    else:
        ref_n, ref_bins = _bins_for_weeks(ref_weeks, slices_order, demand_map)
        frozen = closed_d >= ref_until
        if frozen:
            cur.execute(
                "UPDATE hw6_state SET drift_ref_frozen = TRUE, drift_ref_json = %s WHERE id = 1",
                (json.dumps({"n": ref_n, "bins": ref_bins}),),
            )

    cur_weeks = full_weeks_in(now_d - timedelta(days=90), now_d, obs_from)
    cur_n, cur_bins = _bins_for_weeks(cur_weeks, slices_order, demand_map)
    all_cur_closed = bool(cur_weeks) and (closed_d >= cur_weeks[-1] + timedelta(days=7))

    threshold = 0.20
    min_obs = 200
    if ref_n == 0 or cur_n == 0:
        stat: float | None = None
        drift_status = "insufficient_data"
    else:
        stat = 0.5 * sum(abs(p - q) for p, q in zip(ref_bins, cur_bins))
        if ref_n < min_obs or cur_n < min_obs:
            drift_status = "insufficient_data"
        elif not frozen or not all_cur_closed:
            drift_status = "ok"
        elif stat >= threshold:
            drift_status = "drift"
        else:
            drift_status = "ok"

    # Forecasts, labels, quality
    cur.execute(
        """
        SELECT request_id, slice, target_week_start, target_week_end, value, model_name, model_version
        FROM hw6_forecasts
        """
    )
    f_rows = cur.fetchall()

    forecasts_total = len(f_rows)
    by_ver_values: dict[tuple[str, str], list[float]] = defaultdict(list)
    by_ver_matured_errs: dict[tuple[str, str], list[float]] = defaultdict(list)
    matured_count = 0
    immature_count = 0

    for _rid, sl, w_start, w_end, val, mname, mver in f_rows:
        fval = float(val)
        by_ver_values[(mname, mver)].append(fval)
        w_start_d = date.fromisoformat(w_start)
        w_end_d = date.fromisoformat(w_end)
        is_matured = (now_d >= w_end_d) and (closed_d >= w_end_d)
        if is_matured:
            matured_count += 1
            if w_start_d >= eval_from:
                fact = float(demand_map.get((sl, w_start), 0))
                by_ver_matured_errs[(mname, mver)].append(abs(fval - fact))
        else:
            immature_count += 1

    forecasts_by_version: dict[str, dict[str, Any]] = {}
    quality_by_version: dict[str, dict[str, Any]] = {}
    min_matured = int(policy["min_matured"])
    quality_threshold = float(policy["quality_threshold"])

    for (mname, mver), vals in sorted(by_ver_values.items()):
        hist = [0, 0, 0, 0, 0]
        for v in vals:
            hist[forecast_hist_index(v)] += 1
        forecasts_by_version.setdefault(mname, {})[mver] = {
            "count": len(vals),
            "mean_value": sum(vals) / len(vals),
            "histogram": hist,
        }
        errs = by_ver_matured_errs.get((mname, mver), [])
        n_m = len(errs)
        if n_m == 0:
            q_entry = {"n": 0, "mae": None, "rmse": None, "status": "not_assessed"}
        else:
            mae = sum(errs) / n_m
            rmse = math.sqrt(sum(e * e for e in errs) / n_m)
            if n_m < min_matured:
                q_status = "insufficient_data"
            elif mae > quality_threshold:
                q_status = "degraded"
            else:
                q_status = "ok"
            q_entry = {"n": n_m, "mae": mae, "rmse": rmse, "status": q_status}
        quality_by_version.setdefault(mname, {})[mver] = q_entry

    stream_health = _get_stream_health(r)

    # Alert evaluation helpers
    cur.execute("SELECT kind FROM hw6_alerts WHERE status = 'open'")
    open_kinds = {row_k[0] for row_k in cur.fetchall()}

    def maybe_open_alert(kind: str, severity: str, reason: str, conflict_cursor: int | None = None) -> None:
        if kind in open_kinds:
            return
        aid = f"{kind}-{uuid.uuid4().hex[:12]}"
        cur.execute(
            """
            INSERT INTO hw6_alerts (id, kind, severity, reason, opened_at, status, acked_at, conflict_cursor)
            VALUES (%s, %s, %s, %s, %s, 'open', NULL, %s)
            """,
            (aid, kind, severity, reason, utc_now_iso(), conflict_cursor),
        )
        open_kinds.add(kind)

    # Step 1 (only when time window closed by POST /admin/time)
    if close_window:
        if window_received >= 20 and (window_invalid / window_received) >= 0.05:
            ratio = window_invalid / window_received
            maybe_open_alert(
                "input_quality",
                "warning",
                f"invalid_events={window_invalid}/{window_received} ({ratio:.4f}>=0.05)",
            )

    # Step 4 (always on report and after time advance)
    if drift_status == "drift" and stat is not None:
        maybe_open_alert("drift", "critical", f"half_l1={stat:.6f}>=0.20,ref_n={ref_n},cur_n={cur_n}")

    if stream_health["oldest_pending_idle_seconds"] >= 120:
        maybe_open_alert(
            "stream_lag",
            "warning",
            f"oldest_pending_idle_seconds={stream_health['oldest_pending_idle_seconds']}>=120",
        )

    conflict_cursor = int(conflicts) + int(requests_conflict)
    cur.execute("SELECT COALESCE(MAX(conflict_cursor), 0) FROM hw6_alerts WHERE kind = 'event_conflict'")
    last_conflict_cursor = int(cur.fetchone()[0])
    if conflict_cursor > last_conflict_cursor:
        maybe_open_alert(
            "event_conflict",
            "warning",
            f"conflicts={conflicts},requests_conflict={requests_conflict}",
            conflict_cursor=conflict_cursor,
        )

    if active_model_name and active_model_version:
        aq = quality_by_version.get(active_model_name, {}).get(active_model_version)
        if aq and aq["status"] == "degraded" and aq["mae"] is not None:
            maybe_open_alert(
                "quality",
                "warning",
                f"mae={aq['mae']:.2f}>{quality_threshold},n={aq['n']}",
            )
        elif "quality" in open_kinds:
            cur.execute("UPDATE hw6_alerts SET status = 'resolved' WHERE kind = 'quality' AND status = 'open'")
            open_kinds.discard("quality")

    conn.commit()

    return {
        "now": now_str,
        "closed_until": closed_str,
        "input_quality": {
            "received_total": int(received_total),
            "invalid_events": int(invalid_events),
            "conflicts": int(conflicts),
            "closed_past_rejected": int(closed_past_rejected),
            "duplicates": int(duplicates),
            "attributed_new": int(attributed_new),
            "since_last_advance": {
                "received": int(since_received),
                "invalid_events": int(since_invalid),
            },
        },
        "drift": {
            "status": drift_status,
            "statistic": stat,
            "threshold": threshold,
            "min_observations": min_obs,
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
        },
        "forecasts": {
            "total": forecasts_total,
            "by_version": forecasts_by_version,
        },
        "stream_health": stream_health,
        "labels": {
            "matured": matured_count,
            "immature": immature_count,
        },
        "quality": {
            "by_version": quality_by_version,
        },
    }


def _esc_label(v: str) -> str:
    return v.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def render_prometheus_metrics(conn, r: Any) -> str:
    report = compute_report_and_alerts(conn, r, close_window=False)
    cur = conn.cursor()
    cur.execute(
        "SELECT slice, model_name, model_version, value FROM hw6_forecasts"
    )
    f_rows = cur.fetchall()
    cur.execute("SELECT kind FROM hw6_alerts WHERE status = 'open'")
    open_kinds = {row[0] for row in cur.fetchall()}

    lines: list[str] = []
    iq = report["input_quality"]
    lines.append("# HELP hw6_events_total Total events processed by outcome")
    lines.append("# TYPE hw6_events_total counter")
    ev_counts = {
        "accepted": iq["attributed_new"],
        "invalid_event": iq["invalid_events"],
        "conflict": iq["conflicts"],
        "closed_past": iq["closed_past_rejected"],
        "duplicate": iq["duplicates"],
    }
    for k, cnt in ev_counts.items():
        lines.append(f'hw6_events_total{{kind="{k}"}} {cnt}')

    lines.append("# HELP hw6_forecasts_total Total saved forecasts by model version")
    lines.append("# TYPE hw6_forecasts_total counter")
    for mname, vers in sorted(report["forecasts"]["by_version"].items()):
        for mver, stats in sorted(vers.items()):
            lines.append(
                f'hw6_forecasts_total{{model_name="{_esc_label(mname)}",version="{_esc_label(mver)}"}} {stats["count"]}'
            )

    lines.append("# HELP hw6_forecast_value Forecast value distribution by slice and model version")
    lines.append("# TYPE hw6_forecast_value histogram")
    grouped: dict[tuple[str, str, str], list[float]] = defaultdict(list)
    for sl, mname, mver, val in f_rows:
        grouped[(sl, mname, mver)].append(float(val))
    bounds = (0.0, 1000.0, 10000.0, 50000.0)
    for (sl, mname, mver), vals in sorted(grouped.items()):
        lbl = f'slice="{_esc_label(sl)}",model_name="{_esc_label(mname)}",version="{_esc_label(mver)}"'
        for b in bounds:
            b_str = str(int(b))
            c = sum(1 for v in vals if v <= b)
            lines.append(f'hw6_forecast_value_bucket{{{lbl},le="{b_str}"}} {c}')
        lines.append(f'hw6_forecast_value_bucket{{{lbl},le="+Inf"}} {len(vals)}')
        lines.append(f"hw6_forecast_value_sum{{{lbl}}} {sum(vals):.6f}")
        lines.append(f"hw6_forecast_value_count{{{lbl}}} {len(vals)}")

    lines.append("# HELP hw6_quality_mae Cumulative MAE of matured forecasts by model version")
    lines.append("# TYPE hw6_quality_mae gauge")
    for mname, vers in sorted(report["quality"]["by_version"].items()):
        for mver, q in sorted(vers.items()):
            if q["n"] > 0 and q["mae"] is not None:
                lines.append(
                    f'hw6_quality_mae{{model_name="{_esc_label(mname)}",version="{_esc_label(mver)}"}} {q["mae"]:.6f}'
                )

    lines.append("# HELP hw6_drift_statistic Half-L1 input drift statistic")
    lines.append("# TYPE hw6_drift_statistic gauge")
    if report["drift"]["statistic"] is not None:
        lines.append(f'hw6_drift_statistic {report["drift"]["statistic"]:.9f}')

    lines.append("# HELP hw6_pending Pending entries in Redis Streams")
    lines.append("# TYPE hw6_pending gauge")
    sh = report["stream_health"]
    lines.append(f'hw6_pending{{stream="events"}} {sh["events_pending"]}')
    lines.append(f'hw6_pending{{stream="requests"}} {sh["requests_pending"]}')

    lines.append("# HELP hw6_alerts_open Open alerts by kind")
    lines.append("# TYPE hw6_alerts_open gauge")
    for k in ALERT_KINDS:
        lines.append(f'hw6_alerts_open{{kind="{k}"}} {1 if k in open_kinds else 0}')

    return "\n".join(lines) + "\n"


def main() -> None:
    ensure_schema()
    r = get_redis_client()
    port = int(os.environ.get("MONITOR_PORT", "8084"))

    class MonitorHandler(JsonHandlerBase):
        def do_GET(self):
            parsed = urllib.parse.urlparse(self.path)
            path = parsed.path
            if path == "/health":
                self.send_json(200, {"status": "ok"})
                return
            if path == "/monitor/report":
                conn = get_db_conn()
                try:
                    rep = compute_report_and_alerts(conn, r, close_window=False)
                    self.send_json(200, rep)
                finally:
                    conn.close()
                return
            if path == "/monitor/alerts":
                conn = get_db_conn()
                try:
                    cur = conn.cursor()
                    cur.execute(
                        """
                        SELECT id, kind, severity, reason, opened_at, status, acked_at
                        FROM hw6_alerts
                        ORDER BY seq DESC
                        """
                    )
                    alerts = [
                        {
                            "id": row[0],
                            "kind": row[1],
                            "severity": row[2],
                            "reason": row[3],
                            "opened_at": row[4],
                            "status": row[5],
                            "acked_at": row[6],
                        }
                        for row in cur.fetchall()
                    ]
                    self.send_json(200, {"alerts": alerts})
                finally:
                    conn.close()
                return
            if path == "/metrics":
                conn = get_db_conn()
                try:
                    txt = render_prometheus_metrics(conn, r)
                    self.send_text(200, txt)
                finally:
                    conn.close()
                return
            self.send_error_json(404, "not_found", "unknown endpoint")

        def do_POST(self):
            parsed = urllib.parse.urlparse(self.path)
            path = parsed.path
            if path == "/internal/evaluate_alerts":
                body, err = self.read_json_body(allow_empty=True)
                if err or not isinstance(body, dict):
                    self.send_error_json(400, "invalid_request", "bad json")
                    return
                conn = get_db_conn()
                try:
                    rep = compute_report_and_alerts(
                        conn,
                        r,
                        close_window=bool(body.get("close_window", False)),
                        window_received=int(body.get("window_received", 0)),
                        window_invalid=int(body.get("window_invalid", 0)),
                    )
                    self.send_json(200, rep)
                finally:
                    conn.close()
                return
            if path.startswith("/monitor/alerts/") and path.endswith("/ack"):
                aid = urllib.parse.unquote(path[len("/monitor/alerts/") : -len("/ack")])
                conn = get_db_conn()
                try:
                    cur = conn.cursor()
                    cur.execute(
                        "SELECT id, kind, severity, reason, opened_at, status, acked_at FROM hw6_alerts WHERE id = %s",
                        (aid,),
                    )
                    row = cur.fetchone()
                    if not row:
                        self.send_error_json(404, "alert_not_found", f"alert {aid} not found")
                        return
                    acked_at = row[6]
                    if row[5] != "acknowledged":
                        acked_at = utc_now_iso()
                        cur.execute(
                            "UPDATE hw6_alerts SET status = 'acknowledged', acked_at = %s WHERE id = %s",
                            (acked_at, aid),
                        )
                        conn.commit()
                    self.send_json(
                        200,
                        {
                            "id": row[0],
                            "kind": row[1],
                            "severity": row[2],
                            "reason": row[3],
                            "opened_at": row[4],
                            "status": "acknowledged",
                            "acked_at": acked_at,
                        },
                    )
                finally:
                    conn.close()
                return
            self.send_error_json(404, "not_found", "unknown endpoint")

    server = run_http_server("0.0.0.0", port, MonitorHandler)
    server.serve_forever()


if __name__ == "__main__":
    main()
