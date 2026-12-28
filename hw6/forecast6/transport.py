import json
import logging
import os
import threading
import time

from .common import APIError, FEATURES, GROUP, STREAMS, stamp
from .models import call_model

POINTS = {
    "after_state_write": "event",
    "after_choice_write": "forecast",
    "after_result_write_before_ack": "forecast",
}
EMPTY_PAUSE = {"armed": False, "kind": None, "paused_at": None, "detail": None}
LOG = logging.getLogger(__name__)


def redis_client():
    from redis import Redis
    return Redis.from_url(
        os.environ.get("HW6_REDIS_URL", "redis://redis:6379/0"),
        decode_responses=True, encoding_errors="replace", socket_timeout=5,
    )


def ensure_groups(redis):
    from redis.exceptions import ResponseError
    for stream in STREAMS.values():
        try:
            redis.xgroup_create(stream, GROUP, id="0", mkstream=True)
        except ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise


def stream_health(redis, require_groups=True):
    health = {"oldest_pending_idle_seconds": 0}
    for kind, stream in STREAMS.items():
        try:
            pending = redis.xpending(stream, GROUP)
        except Exception as exc:
            if not require_groups and "NOGROUP" in str(exc):
                health[kind + "s_pending"] = 0
                continue
            raise
        health[kind + "s_pending"] = pending["pending"]
        if pending["pending"]:
            # Entries are ordered by stream ID and this worker claims only at startup.
            oldest = redis.xpending_range(stream, GROUP, "-", "+", 1)
            if oldest:
                health["oldest_pending_idle_seconds"] = max(
                    health["oldest_pending_idle_seconds"], oldest[0]["time_since_delivered"] / 1000,
                )
    return health


def pause_view(state, db):
    return {key: value for key, value in (state.get(db, "pause") or EMPTY_PAUSE).items() if key != "point"}


def payload_of(fields, kind):
    allowed = {"payload", "batch_id"} if kind == "request" else {"payload"}
    if "payload" not in fields or not fields.keys() <= allowed:
        return None
    try:
        return json.loads(fields["payload"])
    except (ValueError, RecursionError):
        return None


class Worker:
    def __init__(self, state, registry, redis):
        self.state = state
        self.registry = registry
        self.redis = redis
        self.attempted = {}

    def is_paused(self, kind):
        with self.state.transaction(write=False) as db:
            pause = pause_view(self.state, db)
        return pause["paused_at"] and pause["kind"] == kind

    def stop_at(self, db, point, kind, entry, payload, job=None):
        pause = self.state.get(db, "pause") or EMPTY_PAUSE
        if not pause["armed"] or pause.get("point") != point or pause["kind"] != kind:
            return False
        key = "event_id" if kind == "event" else "request_id"
        identifier = payload.get(key) if isinstance(payload, dict) else None
        detail = {"id": entry, "event_id": None, "request_id": None, key: identifier}
        if job is not None:
            detail.update(model_name=job["model_name"], model_version=job["version"], slice=job["slice"])
        self.state.put(db, "pause", {**pause, "armed": False, "paused_at": stamp(), "detail": detail})
        return True

    def wait_resume(self, kind):
        while self.is_paused(kind):
            time.sleep(0.035)

    def ack(self, kind, *entries):
        if entries:
            self.redis.xack(STREAMS[kind], GROUP, *entries)

    def process_events(self, entries):
        while entries:
            self.wait_resume("event")
            committed = []
            with self.state.transaction() as db:
                for entry, fields in entries:
                    payload = payload_of(fields, "event")
                    if self.stop_at(db, "after_receive", "event", entry, payload):
                        break
                    applied = self.state.apply_event(db, entry, payload)
                    if applied and self.stop_at(db, "after_state_write", "event", entry, payload):
                        break
                    committed.append(entry)
            self.ack("event", *committed)
            entries = entries[len(committed):]

    def process_request(self, entry, fields):
        self.wait_resume("forecast")
        payload = payload_of(fields, "request")
        with self.state.transaction() as db:
            paused = self.stop_at(db, "after_receive", "forecast", entry, payload)
        if paused:
            self.wait_resume("forecast")
        with self.state.transaction() as db:
            outcome = self.state.choose(db, entry, payload, fields.get("batch_id"))
            if outcome == "chosen":
                job = self.state.job(db, payload["request_id"])
                self.stop_at(db, "after_choice_write", "forecast", entry, payload, job)
        if outcome == "ack":
            self.ack("request", entry)
        else:
            self.wait_resume("forecast")
            self.try_job(entry)

    def try_job(self, entry):
        with self.state.transaction(write=False) as db:
            job = db.execute("SELECT * FROM jobs WHERE stream_id=?", (entry,)).fetchone()
            schema = self.state.release_schema(db, job["epoch"]) if job else None
        if job is None or job["model_name"] is None:
            return
        if job["result"] is not None:
            self.ack("request", entry)
            return
        try:
            address = self.registry.address(job["model_name"], job["version"])
            snapshot = dict(zip(FEATURES, json.loads(job["features"])))
            value = call_model(address, [snapshot[feature] for feature in schema or FEATURES], job["request_id"])
        except APIError as exc:
            LOG.debug("Model call for %s: %s", job["request_id"], exc)
            value = None
        with self.state.transaction() as db:
            complete = self.state.record_call(db, job, value)
            if complete:
                self.stop_at(
                    db, "after_result_write_before_ack", "forecast", entry,
                    {"request_id": job["request_id"]},
                )
        if complete:
            self.attempted.pop(entry, None)
            self.wait_resume("forecast")
            self.ack("request", entry)
        else:
            if not job["failed"]:
                LOG.info("Model retry entry=%s model=%.80r version=%.80r", entry, job["model_name"], job["version"])
            self.attempted[entry] = time.monotonic() + 1

    def retry_one(self):
        with self.state.transaction(write=False) as db:
            waiting = db.execute(
                "SELECT stream_id FROM jobs WHERE result IS NULL AND model_name IS NOT NULL",
            ).fetchall()
        earliest = min((row[0] for row in waiting), key=lambda entry: self.attempted.get(entry, 0), default=None)
        if earliest is None or time.monotonic() < self.attempted.get(earliest, 0):
            return False
        self.try_job(earliest)
        return True

    def handle(self, kind, entries):
        if kind == "event":
            self.process_events(entries)
        else:
            for entry, fields in entries:
                self.process_request(entry, fields)

    def recover(self, kind):
        cursor = "0-0"
        while True:
            cursor, entries, _ = self.redis.xautoclaim(
                STREAMS[kind], GROUP, "hw6-worker", 0, cursor, count=128,
            )
            self.handle(kind, entries)
            if cursor == "0-0":
                return

    def loop(self, kind):
        stream = STREAMS[kind]
        while True:
            try:
                self.recover(kind)
                while True:
                    self.wait_resume("event" if kind == "event" else "forecast")
                    with self.state.transaction(write=False) as db:
                        pause = pause_view(self.state, db)
                    handler = "event" if kind == "event" else "forecast"
                    # Keep prefetched work pending until its own durable outcome.
                    # An armed stop still delivers only its next record.
                    count = 1 if pause["armed"] and pause["kind"] == handler else 256
                    records = self.redis.xreadgroup(GROUP, "hw6-worker", {stream: ">"}, count=count)
                    if records:
                        self.handle(kind, records[0][1])
                    retried = kind == "request" and self.retry_one()
                    if not records and not retried:
                        time.sleep(0.025)
            except Exception:
                LOG.exception("Retrying %s stream after an unexpected error", kind)
                time.sleep(1)

    def run(self):
        with self.state.transaction() as db:
            self.state.put(db, "pause", EMPTY_PAUSE)
        ensure_groups(self.redis)
        for kind in STREAMS:
            threading.Thread(target=self.loop, args=(kind,), name=kind).start()
