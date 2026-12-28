import json
import math
from bisect import bisect_left, bisect_right
from collections import defaultdict
from uuid import uuid4

from .common import APIError, WINDOW, WEEK, parse_date, stamp, weeks
from .state import EVENT_COUNTS

ALERT_KINDS = ("drift", "input_quality", "event_conflict", "stream_lag", "quality")
BUCKETS = (0, 1000, 10000, 50000)


class Monitor:
    def __init__(self, state):
        self.state = state
        self.config = state.config

    def distribution(self, db, start, end):
        calendar = list(weeks(max(start, self.config.day("observed_from")), end))
        if not calendar:
            return 0, [0.0] * 5, None
        values = db.execute(
            "SELECT trips FROM weekly WHERE week>=? AND week<=?",
            (calendar[0].isoformat(), calendar[-1].isoformat()),
        )
        n = len(calendar) * len(self.config.slices)
        counts = [n, 0, 0, 0, 0]
        for (demand,) in values:
            if demand:
                counts[bisect_right((1, 1000, 10000, 50000), demand)] += 1
                counts[0] -= 1
        return n, [count / n for count in counts], calendar[-1] + WEEK

    def drift(self, db, now, closed):
        ref_end = self.config.day("reference_until")
        ref_start = ref_end - WINDOW
        ref_n, ref_bins, _ = self.distribution(db, ref_start, ref_end)
        n, bins, last_end = self.distribution(db, now - WINDOW, now)
        frozen = closed >= ref_end
        stat = 0.5 * sum(abs(p - q) for p, q in zip(ref_bins, bins)) if n and ref_n else None
        if min(n, ref_n) < 200:
            status = "insufficient_data"
        else:
            status = "drift" if frozen and closed >= last_end and stat >= 0.20 - 1e-12 else "ok"
        return {
            "status": status, "statistic": stat, "threshold": 0.20, "min_observations": 200,
            "reference": {
                "from": ref_start.isoformat(), "until": ref_end.isoformat(),
                "n": ref_n, "bins": ref_bins, "frozen": frozen,
            },
            "current": {"n": n, "bins": bins},
        }

    def jobs(self, db):
        return db.execute(
            """SELECT j.slice, j.week, j.week_end, j.model_name, j.version, j.value,
                      COALESCE(w.trips, 0) AS fact
               FROM jobs j LEFT JOIN weekly w ON j.slice=w.slice AND j.week=w.week
               WHERE j.result IS NOT NULL"""
        )

    def summarize(self, db):
        counts = defaultdict(lambda: {"count": 0, "sum": 0.0, "histogram": [0] * 5})
        quality = defaultdict(lambda: {"n": 0, "absolute": 0.0, "squared": 0.0, "recent": 0})
        matured = 0
        closed = self.state.get(db, "closed_until")
        now = parse_date(self.state.get(db, "now"))
        window = (now - WINDOW).isoformat()
        eval_start = self.config.request["eval_from"]
        series = defaultdict(lambda: {"count": 0, "sum": 0.0, "histogram": [0] * 5})
        for row in self.jobs(db):
            pair = (row["model_name"], row["version"])
            value = row["value"]
            bucket = bisect_left(BUCKETS, value)
            for summary in (counts[pair], series[(*pair, row["slice"])]):
                summary["count"] += 1
                summary["sum"] += value
                summary["histogram"][bucket] += 1
            if row["week_end"] <= closed:
                matured += 1
                if row["week"] >= eval_start:
                    error = abs(value - row["fact"])
                    q = quality[pair]
                    q["n"] += 1
                    q["absolute"] += error
                    q["squared"] += error * error
                    q["recent"] += int(window <= row["week"] < now.isoformat())
        forecasts, scores = {}, {}
        n_forecasts = 0
        for (name, version), stats in counts.items():
            n_forecasts += stats["count"]
            forecasts.setdefault(name, {})[version] = {
                "count": stats["count"], "mean_value": stats["sum"] / stats["count"],
                "histogram": stats["histogram"],
            }
            q = quality[(name, version)]
            n = q["n"]
            mae = q["absolute"] / n if n else None
            if not n:
                status = "not_assessed"
            elif n < self.config.policy["min_matured"]:
                status = "insufficient_data"
            else:
                status = "degraded" if mae > self.config.policy["quality_threshold"] else "ok"
            scores.setdefault(name, {})[version] = {
                "n": n, "mae": mae, "rmse": math.sqrt(q["squared"] / n) if n else None, "status": status,
            }
        active = self.state.get(db, "model")
        selected = (active["model_name"], active["model_version"])
        details = {
            "forecasts": {"total": n_forecasts, "by_version": forecasts},
            "quality": {"by_version": scores},
            "labels": {"matured": matured, "immature": n_forecasts - matured},
        }
        active_quality = scores.get(selected[0], {}).get(selected[1], {})
        return details, active_quality, quality[selected]["recent"], series

    def make_report(self, db, health, evaluate=False):
        now = self.state.get(db, "now")
        closed = self.state.get(db, "closed_until")
        counts = dict(db.execute("SELECT key,value FROM counters"))
        details, active, recent, series = self.summarize(db)
        drift = self.drift(db, parse_date(now), parse_date(closed))
        if evaluate:
            cursor = counts["conflicts"] + counts["requests_conflict"]
            if cursor > self.state.get(db, "conflict_cursor"):
                if self.open_alert(db, "event_conflict", f"conflict cursor={cursor}"):
                    self.state.put(db, "conflict_cursor", cursor)
            if health["oldest_pending_idle_seconds"] >= 120:
                self.open_alert(db, "stream_lag", f"oldest pending idle={health['oldest_pending_idle_seconds']} seconds")
            if drift["status"] == "drift":
                self.open_alert(db, "drift", f"half L1={drift['statistic']:.6g}")
            if active.get("status") == "degraded":
                self.open_alert(db, "quality", f"active model MAE={active['mae']:.6g}, n={active['n']}")
        report = {
            "now": now, "closed_until": closed, "drift": drift, "stream_health": health,
            "input_quality": {
                **{name: counts[name] for name in ("received_total", *EVENT_COUNTS.values())},
                "since_last_advance": {
                    "received": self.state.get(db, "window_received"),
                    "invalid_events": self.state.get(db, "window_invalid"),
                },
            },
            **details,
        }
        trigger = active.get("status") == "degraded" and recent >= self.config.policy["min_matured"]
        return report, trigger, series

    def advance(self, db, body, health):
        old_now = self.state.get(db, "now")
        old_closed = self.state.get(db, "closed_until")
        now, closed = body["now"], body["closed_until"]
        if not (
            old_now <= now <= self.config.request["observed_until"]
            and old_closed <= closed <= now
        ):
            raise APIError("invalid_request")
        if (old_now, old_closed) == (now, closed):
            return False
        received = self.state.get(db, "window_received")
        invalid = self.state.get(db, "window_invalid")
        if received >= 20 and invalid * 20 >= received:
            self.open_alert(db, "input_quality", f"invalid events={invalid}/{received} in the closed window")
        self.state.put(db, "window_received", 0)
        self.state.put(db, "window_invalid", 0)
        self.state.put(db, "now", now)
        self.state.put(db, "closed_until", closed)
        _, trigger, _ = self.make_report(db, health, evaluate=True)
        return now != old_now and trigger

    @staticmethod
    def open_alert(db, kind, reason):
        if db.execute("SELECT 1 FROM alerts WHERE kind=? AND acked_at IS NULL", (kind,)).fetchone():
            return False
        db.execute(
            "INSERT INTO alerts(id,kind,severity,reason,opened_at) VALUES (?,?,?,?,?)",
            (uuid4().hex, kind, "critical" if kind == "drift" else "warning", reason, stamp()),
        )
        return True

    @staticmethod
    def alert(row):
        return {
            **{key: row[key] for key in ("id", "kind", "severity", "reason", "opened_at", "acked_at")},
            "status": "acknowledged" if row["acked_at"] else "open",
        }

    def alerts(self, db):
        return [self.alert(row) for row in db.execute("SELECT * FROM alerts ORDER BY seq DESC")]

    def ack(self, db, key):
        db.execute("UPDATE alerts SET acked_at=COALESCE(acked_at,?) WHERE id=?", (stamp(), key))
        row = db.execute("SELECT * FROM alerts WHERE id=?", (key,)).fetchone()
        if row is None:
            raise APIError("alert_not_found", 404)
        return self.alert(row)

    def metrics(self, db, health):
        report, _, series = self.make_report(db, health)
        prefix = "hw6_"
        types = {
            "events_total": "counter", "forecasts_total": "counter", "forecast_value": "histogram",
            "quality_mae": "gauge", "drift_statistic": "gauge", "pending": "gauge", "alerts_open": "gauge",
            "quality_threshold": "gauge", "oldest_pending_idle_seconds": "gauge",
        }
        lines = [f"# TYPE {prefix}{name} {metric_type}" for name, metric_type in types.items()]

        def sample(name, value, **labels):
            suffix = "{" + ",".join(
                f"{key}={json.dumps(label, ensure_ascii=False)}" for key, label in labels.items()
            ) + "}" if labels else ""
            lines.append(f"{prefix}{name}{suffix} {value}")

        for kind, field in EVENT_COUNTS.items():
            sample("events_total", report["input_quality"][field], kind=kind)
        for name, versions in report["forecasts"]["by_version"].items():
            for version, stats in versions.items():
                sample("forecasts_total", stats["count"], model_name=name, version=version)
        for name, versions in report["quality"]["by_version"].items():
            for version, quality in versions.items():
                mae = quality["mae"]
                if mae is not None:
                    sample("quality_mae", mae, model_name=name, version=version)
        for (name, version, slice_name), stats in series.items():
            labels = {"model_name": name, "version": version, "slice": slice_name}
            cumulative = 0
            for bound, count in zip((*BUCKETS, "+Inf"), stats["histogram"]):
                cumulative += count
                sample("forecast_value_bucket", cumulative, **labels, le=str(bound))
            sample("forecast_value_count", stats["count"], **labels)
            sample("forecast_value_sum", stats["sum"], **labels)
        if report["drift"]["statistic"] is not None:
            sample("drift_statistic", report["drift"]["statistic"])
        for stream in ("events", "requests"):
            sample("pending", health[stream + "_pending"], stream=stream)
        opened = dict(db.execute("SELECT kind,COUNT(*) FROM alerts WHERE acked_at IS NULL GROUP BY kind"))
        for kind in ALERT_KINDS:
            sample("alerts_open", opened.get(kind, 0), kind=kind)
        sample("quality_threshold", self.config.policy["quality_threshold"])
        sample("oldest_pending_idle_seconds", health["oldest_pending_idle_seconds"])
        return "\n".join(lines) + "\n"
