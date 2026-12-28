import json
import os
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4

from .common import (
    APIError, STREAMS, WEEK, dump, monday, parse_date, redis_id, require,
    shape, stamp, strings, vector, version_pair,
)

EVENT_COUNTS = {
    "accepted": "attributed_new", "invalid_event": "invalid_events",
    "conflict": "conflicts", "closed_past": "closed_past_rejected",
    "duplicate": "duplicates",
}
COUNTS = (
    "received_total", *EVENT_COUNTS.values(), "requests_invalid", "requests_conflict",
    "forecasts_written",
)
REJECTIONS = {"invalid_event", "conflict", "closed_past", "invalid_request"}
MODEL_DEFAULTS = {
    **version_pair(), "activation_id": None, "state_id": None,
    "last_evaluation": None, "last_rollback": None, "failure_streak": 0,
    "previous_version": None, "previous_model_name": None, "armed": False,
    "carried_streak": False, "previous_epoch": None,
}
SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS counters (key TEXT PRIMARY KEY, value INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS event_keys (
    event_id TEXT PRIMARY KEY, zone INTEGER, day TEXT, trips INTEGER
);
CREATE TABLE IF NOT EXISTS daily (
    zone INTEGER, day TEXT, trips INTEGER, PRIMARY KEY (zone, day)
);
CREATE INDEX IF NOT EXISTS daily_day ON daily(day);
CREATE TABLE IF NOT EXISTS weekly (
    slice TEXT, week TEXT, trips INTEGER, PRIMARY KEY (slice, week)
);
CREATE TABLE IF NOT EXISTS journal (
    seq INTEGER PRIMARY KEY, kind TEXT, id TEXT, outcome TEXT, rejection TEXT,
    UNIQUE(kind, id)
);
CREATE INDEX IF NOT EXISTS journal_kind_seq ON journal(kind, seq);
CREATE INDEX IF NOT EXISTS journal_waiting ON journal(kind, seq) WHERE outcome IS NULL;
CREATE INDEX IF NOT EXISTS journal_rejections ON journal(seq) WHERE rejection IS NOT NULL;
CREATE TABLE IF NOT EXISTS batches (
    id TEXT PRIMARY KEY, model_name TEXT, version TEXT, epoch TEXT
);
CREATE TABLE IF NOT EXISTS jobs (
    request_id TEXT PRIMARY KEY, stream_id TEXT UNIQUE, slice TEXT, week TEXT,
    week_end TEXT, batch TEXT, model_name TEXT, version TEXT, epoch TEXT,
    features TEXT, result TEXT, failed INTEGER DEFAULT 0, value REAL
);
CREATE INDEX IF NOT EXISTS jobs_unfinished ON jobs(stream_id) WHERE result IS NULL;
CREATE TABLE IF NOT EXISTS release_schemas (
    epoch TEXT PRIMARY KEY, features TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS operations (
    kind TEXT, id TEXT, payload TEXT, response TEXT, signature TEXT,
    PRIMARY KEY (kind, id)
);
CREATE TABLE IF NOT EXISTS alerts (
    seq INTEGER PRIMARY KEY, id TEXT UNIQUE, kind TEXT, severity TEXT,
    reason TEXT, opened_at TEXT, acked_at TEXT
);
"""


class State:
    def __init__(self, config, path=None):
        self.config = config
        self.path = Path(path or os.environ.get("HW6_DB", "/state/hw6.sqlite"))
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.connection() as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript(SCHEMA)
        start = config.request["observed_from"]
        with self.transaction() as db:
            for key, value in {
                "now": start, "closed_until": start, "model": MODEL_DEFAULTS,
                "last_event_id": "0-0",
                "window_received": 0, "window_invalid": 0, "conflict_cursor": 0,
            }.items():
                db.execute("INSERT OR IGNORE INTO meta VALUES (?,?)", (key, dump(value)))
            db.executemany("INSERT OR IGNORE INTO counters VALUES (?,0)", [(key,) for key in COUNTS])

    @contextmanager
    def connection(self):
        db = sqlite3.connect(self.path, isolation_level=None, timeout=15)
        db.row_factory = sqlite3.Row
        try:
            yield db
        finally:
            db.close()

    @contextmanager
    def transaction(self, write=True):
        with self.connection() as db:
            db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            try:
                yield db
                db.commit()
            except BaseException:
                db.rollback()
                raise

    @staticmethod
    def get(db, key):
        row = db.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return json.loads(row[0]) if row else None

    @staticmethod
    def put(db, key, value):
        db.execute(
            "INSERT INTO meta VALUES (?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, dump(value)),
        )

    @staticmethod
    def incr(db, key):
        db.execute("UPDATE counters SET value=value+1 WHERE key=?", (key,))

    @staticmethod
    def job(db, request_id):
        return db.execute("SELECT * FROM jobs WHERE request_id=?", (request_id,)).fetchone()

    @staticmethod
    def boundary(db, kind):
        waiting = db.execute(
            "SELECT seq FROM journal WHERE kind=? AND outcome IS NULL ORDER BY seq LIMIT 1", (kind,),
        ).fetchone()
        seq_limit = waiting[0] if waiting else 2**63 - 1
        row = db.execute(
            "SELECT id FROM journal WHERE kind=? AND seq<? ORDER BY seq DESC LIMIT 1", (kind, seq_limit),
        ).fetchone()
        return row[0] if row else "0-0"

    @staticmethod
    def demand(db, name, week):
        row = db.execute("SELECT trips FROM weekly WHERE slice=? AND week=?", (name, week)).fetchone()
        return row[0] if row else 0

    def features(self, db, name, day):
        rows = db.execute(
            "SELECT week,trips FROM weekly WHERE slice=? AND week>=? AND week<?",
            (name, (day - WEEK * 52).isoformat(), day.isoformat()),
        )
        history = {row["week"]: row["trips"] for row in rows}
        return vector(day, lambda start: history.get(start.isoformat(), 0))

    def terminal(self, db, kind, entry, outcome, payload, detail=None):
        rejection = None
        if outcome in REJECTIONS:
            key = "event_id" if kind == "event" else "request_id"
            identifier = payload.get(key) if isinstance(payload, dict) else None
            rejection = dump({
                "id": entry, "kind": kind, "reason": outcome, "at": stamp(),
                "event_id": None, "request_id": None, "detail": detail,
                key: identifier if isinstance(identifier, str) else None,
            })
        db.execute(
            """INSERT INTO journal(kind,id,outcome,rejection) VALUES (?,?,?,?)
               ON CONFLICT(kind,id) DO UPDATE SET outcome=excluded.outcome,rejection=excluded.rejection""",
            (kind, entry, outcome, rejection),
        )
        if kind == "event":
            self.incr(db, "received_total")
            self.incr(db, EVENT_COUNTS[outcome])
            self.put(db, "window_received", self.get(db, "window_received") + 1)
            if outcome == "invalid_event":
                self.put(db, "window_invalid", self.get(db, "window_invalid") + 1)
        elif outcome in ("invalid_request", "conflict"):
            self.incr(db, "requests_invalid" if outcome == "invalid_request" else "requests_conflict")

    def apply_event(self, db, entry, payload):
        if db.execute("SELECT 1 FROM journal WHERE kind='event' AND id=?", (entry,)).fetchone():
            return False
        outcome, detail = self.event_outcome(db, payload)
        self.terminal(db, "event", entry, outcome, payload, detail)
        self.put(db, "last_event_id", entry)
        return True

    def event_outcome(self, db, event):
        if not shape(event, "event_id zone_id date trip_count"):
            return "invalid_event", None
        key, zone, day, trips = (event[field] for field in ("event_id", "zone_id", "date", "trip_count"))
        if (
            not isinstance(key, str) or type(zone) is not int or zone not in self.config.zones
            or type(trips) is not int or not 0 <= trips <= 2**63 - 1
        ):
            return "invalid_event", None
        try:
            parsed = parse_date(day)
        except ValueError:
            return "invalid_event", None
        prior = db.execute("SELECT zone,day,trips FROM event_keys WHERE event_id=?", (key,)).fetchone()
        if prior is not None:
            return ("duplicate", None) if tuple(prior) == (zone, day, trips) else ("conflict", "event_id")
        if day < self.get(db, "closed_until"):
            return "closed_past", None
        prior = db.execute("SELECT trips FROM daily WHERE zone=? AND day=?", (zone, day)).fetchone()
        if prior is not None and prior[0] != trips:
            return "conflict", "daily_pair"
        db.execute("INSERT INTO event_keys VALUES (?,?,?,?)", (key, zone, day, trips))
        if prior is None:
            db.execute("INSERT INTO daily VALUES (?,?,?)", (zone, day, trips))
            db.execute(
                """INSERT INTO weekly VALUES (?,?,?)
                   ON CONFLICT(slice,week) DO UPDATE SET trips=trips+excluded.trips""",
                (self.config.zones[zone], monday(parsed).isoformat(), trips),
            )
        return "accepted", None

    def request_schema(self, payload):
        if not strings(payload, "request_id slice as_of") or payload["slice"] not in self.config.slices:
            return None
        try:
            day = parse_date(payload["as_of"])
            day + WEEK
        except (ValueError, OverflowError):
            return None
        return day if day.weekday() == 0 else None

    @staticmethod
    def same_job(job, payload):
        return job["slice"] == payload["slice"] and job["week"] == payload["as_of"]

    def choose(self, db, entry, payload, batch):
        journal = db.execute(
            "SELECT outcome FROM journal WHERE kind='request' AND id=?", (entry,),
        ).fetchone()
        if journal:
            return "ack" if journal[0] is not None else "retry"

        day = self.request_schema(payload)
        if day is None:
            self.terminal(db, "request", entry, "invalid_request", payload)
            return "ack"
        key, name, week = (payload[field] for field in ("request_id", "slice", "as_of"))
        prior = self.job(db, key)
        if prior:
            if self.same_job(prior, payload):
                self.terminal(db, "request", entry, "duplicate", payload)
            else:
                self.terminal(db, "request", entry, "conflict", payload, "request_id")
            return "ack"
        if week != self.get(db, "now"):
            self.terminal(db, "request", entry, "invalid_request", payload)
            return "ack"

        active = self.get(db, "model")
        choice = (active["model_name"], active["model_version"], active["state_id"])
        if batch is not None:
            db.execute("INSERT OR IGNORE INTO batches VALUES (?,?,?,?)", (batch, *choice))
            choice = tuple(db.execute(
                "SELECT model_name,version,epoch FROM batches WHERE id=?", (batch,),
            ).fetchone())
        save = (key, entry, name, week, (day + WEEK).isoformat(), batch, *choice)
        db.execute(
            """INSERT INTO jobs(request_id,stream_id,slice,week,week_end,batch,model_name,version,epoch,features)
               VALUES (?,?,?,?,?,?,?,?,?,?)""",
            (*save, dump(self.features(db, name, day))),
        )
        db.execute("INSERT INTO journal(kind,id) VALUES ('request',?)", (entry,))
        return "chosen"

    def record_call(self, db, job, value):
        active = self.get(db, "model")
        current_epoch = job["epoch"] == active["state_id"]
        if value is None:
            if not job["failed"]:
                db.execute("UPDATE jobs SET failed=1 WHERE request_id=?", (job["request_id"],))
                if current_epoch:
                    if active.get("carried_streak"):
                        active["failure_streak"] = 0
                        active["carried_streak"] = False
                    active["failure_streak"] += 1
                    self.put(db, "model", active)
                    if (
                        active["armed"] and active["previous_version"] is not None
                        and active["failure_streak"] >= self.config.policy["rollback_failures"]
                    ):
                        self.rollback(db, "automatic", {
                            "rollback_id": uuid4().hex,
                            "reason": f"Model calls failed for {active['failure_streak']} consecutive jobs",
                        })
            return False

        result = {
            "request_id": job["request_id"], "slice": job["slice"],
            "target_week_start": job["week"], "target_week_end": job["week_end"],
            "status": "ok", "value": value, **version_pair(job["model_name"], job["version"]),
            "educational_now": job["week"], "created_at": stamp(),
        }
        db.execute("UPDATE jobs SET result=?,value=? WHERE request_id=?", (dump(result), value, job["request_id"]))
        self.terminal(db, "request", job["stream_id"], "ok", None)
        self.incr(db, "forecasts_written")
        if current_epoch and active["failure_streak"]:
            active["failure_streak"] = 0
            active["carried_streak"] = False
            self.put(db, "model", active)
        return True

    @staticmethod
    def release_schema(db, epoch):
        row = db.execute("SELECT features FROM release_schemas WHERE epoch=?", (epoch,)).fetchone()
        return json.loads(row[0]) if row else None

    def transition(self, db, active, target, activation_id, schema, armed, streak=0):
        active.update(
            previous_model_name=active["model_name"], previous_version=active["model_version"],
            previous_epoch=active["state_id"],
            model_name=target[0], model_version=target[1], activation_id=activation_id,
            state_id=uuid4().hex, failure_streak=streak, armed=armed, carried_streak=streak > 0,
        )
        self.put(db, "model", active)
        db.execute("INSERT INTO release_schemas VALUES (?,?)", (active["state_id"], dump(schema)))
        choice = (*target, active["state_id"])
        db.execute("UPDATE jobs SET model_name=?,version=?,epoch=? WHERE model_name IS NULL", choice)
        db.execute("UPDATE batches SET model_name=?,version=?,epoch=? WHERE model_name IS NULL", choice)

    @staticmethod
    def operation(db, kind, key, payload):
        row = db.execute(
            "SELECT payload,response,signature FROM operations WHERE kind=? AND id=?", (kind, key),
        ).fetchone()
        if row and row["payload"] != dump(payload):
            raise APIError("conflict", 409)
        return json.loads(row["response"]) if row else None

    @staticmethod
    def save_operation(db, kind, key, payload, response, signature=None):
        db.execute(
            "INSERT INTO operations VALUES (?,?,?,?,?)",
            (kind, key, dump(payload), dump(response), dump(signature)),
        )

    def rollback(self, db, kind, payload):
        key = payload["rollback_id"]
        saved = self.operation(db, "rollback", key, payload)
        if saved:
            return saved
        active = self.get(db, "model")
        target = (active["previous_model_name"], active["previous_version"])
        if target[1] is None:
            raise APIError("no_previous_version", 409)
        active["last_rollback"] = {
            **payload, "kind": kind, "at": stamp(),
            "from": version_pair(active["model_name"], active["model_version"]),
            "to": version_pair(*target),
        }
        self.transition(
            db, active, target, key, self.release_schema(db, active.get("previous_epoch")), armed=False,
            streak=active["failure_streak"] if kind == "automatic" else 0,
        )
        result = {field: active[field] for field in (
            "model_name", "model_version", "state_id", "previous_version",
            "previous_model_name", "last_rollback",
        )}
        result["rollback_id"] = key
        self.save_operation(db, "rollback", key, payload, result)
        return result

    @staticmethod
    def model(db):
        result = State.get(db, "model")
        result.pop("armed")
        result.pop("carried_streak", None)
        result.pop("previous_epoch", None)
        return result

    def status(self, db, health):
        return {
            **dict(db.execute("SELECT key,value FROM counters")),
            **{key: self.get(db, key) for key in ("now", "closed_until", "last_event_id")},
            "last_request_id": self.boundary(db, "request"),
            **{key: health[key] for key in ("events_pending", "requests_pending")},
        }

    def rejections(self, db, query):
        require(set(query) <= {"limit", "before", "kind", "reason"})
        try:
            limit = int(query.get("limit", "100"))
            cursor = query.get("before")
            if cursor:
                at, kind = cursor.split(":")
                require(kind in STREAMS)
                cursor = (*redis_id(at), kind == "event")
            else:
                require("before" not in query)
        except ValueError as exc:
            raise APIError("invalid_request") from exc
        kind, reason = query.get("kind"), query.get("reason")
        require(1 <= limit <= 1000 and (kind is None or kind in STREAMS))
        require(reason is None or reason in REJECTIONS)

        def order(record):
            return (*redis_id(record["id"]), record["kind"] == "event")

        records = [json.loads(row[0]) for row in db.execute(
            "SELECT rejection FROM journal WHERE rejection IS NOT NULL",
        )]
        return sorted(
            (item for item in records if (kind is None or item["kind"] == kind)
             and (reason is None or item["reason"] == reason)
             and (cursor is None or order(item) < cursor)), key=order, reverse=True,
        )[:limit]
