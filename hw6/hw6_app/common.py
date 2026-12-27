from __future__ import annotations

import hashlib
import json
import math
import os
import time
import urllib.error
import urllib.request
from datetime import date, datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any


COURSE_FEATURE_ORDER = [
    "lag_1",
    "lag_2",
    "lag_4",
    "lag_8",
    "lag_52",
    "ma_4",
    "ma_8",
    "ma_52",
    "week_sin",
    "week_cos",
    "trend",
]

TREND_ORIGIN = date(2015, 1, 5)
EVENTS_STREAM = "hw6:events"
REQUESTS_STREAM = "hw6:requests"
CONSUMER_GROUP = "hw6-workers"
PAYLOAD_FIELD = "payload"
ALERT_KINDS = ("drift", "input_quality", "event_conflict", "stream_lag", "quality")
EVENT_REJECTION_REASONS = ("invalid_event", "conflict", "closed_past")
REQUEST_REJECTION_REASONS = ("invalid_request", "conflict")
ALL_REJECTION_REASONS = ("invalid_event", "conflict", "closed_past", "invalid_request")


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_iso_date(val: Any) -> date | None:
    if not isinstance(val, str) or len(val) != 10:
        return None
    try:
        dt = date.fromisoformat(val)
        return dt if dt.isoformat() == val else None
    except ValueError:
        return None


def is_monday(d: date) -> bool:
    return d.weekday() == 0


def week_monday(d: date) -> date:
    return d - timedelta(days=d.weekday())


def full_weeks_in(win_from: date, win_until: date, observed_from: date) -> list[date]:
    start = max(win_from, observed_from)
    rem = (7 - start.weekday()) % 7
    first_mon = start + timedelta(days=rem)
    weeks: list[date] = []
    cur = first_mon
    while cur + timedelta(days=7) <= win_until:
        weeks.append(cur)
        cur += timedelta(days=7)
    return weeks


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def parse_entry_id(entry_id: str) -> tuple[int, int]:
    parts = entry_id.split("-", 1)
    if len(parts) != 2:
        raise ValueError(f"invalid entry id: {entry_id}")
    return int(parts[0]), int(parts[1])


def compare_entry_ids(a: str, b: str) -> int:
    pa = parse_entry_id(a)
    pb = parse_entry_id(b)
    if pa < pb:
        return -1
    if pa > pb:
        return 1
    return 0


def load_slices(input_dir: str | Path | None = None) -> tuple[list[str], dict[str, list[int]], dict[int, str]]:
    base = Path(input_dir or os.environ.get("HW6_INPUT_DIR", "/input"))
    path = base / "slices.json"
    doc = json.loads(path.read_text(encoding="utf-8"))
    slices_map: dict[str, list[int]] = {}
    zone_to_slice: dict[int, str] = {}
    order: list[str] = []
    raw = doc["slices"]
    if isinstance(raw, dict):
        for name, zones in raw.items():
            zlist = [int(z) for z in zones]
            order.append(name)
            slices_map[name] = zlist
            for z in zlist:
                zone_to_slice[z] = name
    else:
        for item in raw:
            name = item["name"]
            zlist = [int(z) for z in item["zones"]]
            order.append(name)
            slices_map[name] = zlist
            for z in zlist:
                zone_to_slice[z] = name
    return order, slices_map, zone_to_slice


def load_request_config(input_dir: str | Path | None = None) -> dict[str, Any]:
    base = Path(input_dir or os.environ.get("HW6_INPUT_DIR", "/input"))
    path = base / "request.json"
    return json.loads(path.read_text(encoding="utf-8"))


def load_policy(input_dir: str | Path | None = None, policy_path: str | Path | None = None) -> dict[str, Any]:
    pp = Path(policy_path or os.environ.get("HW6_POLICY_PATH", "/app/config/policy.json"))
    pol: dict[str, Any] = {}
    if pp.is_file():
        pol.update(json.loads(pp.read_text(encoding="utf-8")))
    try:
        req = load_request_config(input_dir)
        if isinstance(req.get("policy"), dict):
            pol.update(req["policy"])
    except OSError:
        pass
    pol.setdefault("min_matured", 200)
    pol.setdefault("quality_threshold", 4000)
    pol.setdefault("delta", 200)
    pol.setdefault("rollback_failures", 3)
    pol.setdefault("retrain_enabled", True)
    return pol


def compute_course_features(
    weekly_demand: dict[date, int],
    as_of: date,
    observed_from: date,
) -> list[float]:
    def d_week(w: date) -> float:
        if w < observed_from:
            return 0.0
        return float(weekly_demand.get(w, 0))

    lag_1 = d_week(as_of - timedelta(days=7))
    lag_2 = d_week(as_of - timedelta(days=14))
    lag_4 = d_week(as_of - timedelta(days=28))
    lag_8 = d_week(as_of - timedelta(days=56))
    lag_52 = d_week(as_of - timedelta(days=364))
    ma_4 = sum(d_week(as_of - timedelta(days=7 * j)) for j in range(1, 5)) / 4.0
    ma_8 = sum(d_week(as_of - timedelta(days=7 * j)) for j in range(1, 9)) / 8.0
    ma_52 = sum(d_week(as_of - timedelta(days=7 * j)) for j in range(1, 53)) / 52.0
    iso_week = as_of.isocalendar()[1]
    angle = 2.0 * math.pi * (iso_week - 1) / 52.0
    week_sin = math.sin(angle)
    week_cos = math.cos(angle)
    trend = (as_of - TREND_ORIGIN).days / 364.0
    return [
        lag_1,
        lag_2,
        lag_4,
        lag_8,
        lag_52,
        ma_4,
        ma_8,
        ma_52,
        week_sin,
        week_cos,
        trend,
    ]


def compute_features_for_order(
    feature_order: list[str],
    weekly_demand: dict[date, int],
    as_of: date,
    observed_from: date,
) -> list[float] | None:
    base_vals = dict(
        zip(COURSE_FEATURE_ORDER, compute_course_features(weekly_demand, as_of, observed_from))
    )
    m_angle = 2.0 * math.pi * (as_of.month - 1) / 12.0
    base_vals["month_sin"] = math.sin(m_angle)
    base_vals["month_cos"] = math.cos(m_angle)
    out: list[float] = []
    for name in feature_order:
        if name not in base_vals:
            return None
        out.append(float(base_vals[name]))
    return out


def drift_bin_index(demand: int | float) -> int:
    if demand <= 0:
        return 0
    if demand <= 999:
        return 1
    if demand <= 9999:
        return 2
    if demand <= 49999:
        return 3
    return 4


def forecast_hist_index(value: float) -> int:
    if value <= 0.0:
        return 0
    if value <= 1000.0:
        return 1
    if value <= 10000.0:
        return 2
    if value <= 50000.0:
        return 3
    return 4


def get_db_conn():
    import pg8000.dbapi

    return pg8000.dbapi.connect(
        host=os.environ.get("PGHOST", "postgres"),
        port=int(os.environ.get("PGPORT", "5432")),
        user=os.environ.get("PGUSER", "hw6"),
        password=os.environ.get("PGPASSWORD", "hw6"),
        database=os.environ.get("PGDATABASE", "hw6"),
    )


def get_redis_client() -> Any:
    import redis

    url = os.environ.get("REDIS_URL", "redis://redis:6379/0")
    return redis.Redis.from_url(url, decode_responses=True, socket_timeout=5, socket_connect_timeout=5)


SCHEMA_SQL = [
    """
    CREATE TABLE IF NOT EXISTS hw6_state (
        id INTEGER PRIMARY KEY,
        now_date TEXT NOT NULL,
        closed_until TEXT NOT NULL,
        received_total INTEGER NOT NULL DEFAULT 0,
        invalid_events INTEGER NOT NULL DEFAULT 0,
        conflicts INTEGER NOT NULL DEFAULT 0,
        closed_past_rejected INTEGER NOT NULL DEFAULT 0,
        duplicates INTEGER NOT NULL DEFAULT 0,
        attributed_new INTEGER NOT NULL DEFAULT 0,
        requests_invalid INTEGER NOT NULL DEFAULT 0,
        requests_conflict INTEGER NOT NULL DEFAULT 0,
        forecasts_written INTEGER NOT NULL DEFAULT 0,
        since_received INTEGER NOT NULL DEFAULT 0,
        since_invalid INTEGER NOT NULL DEFAULT 0,
        last_event_id TEXT NOT NULL DEFAULT '0-0',
        last_request_id TEXT NOT NULL DEFAULT '0-0',
        active_model_name TEXT,
        active_model_version TEXT,
        activation_id TEXT,
        state_id TEXT,
        previous_model_name TEXT,
        previous_version TEXT,
        failure_streak INTEGER NOT NULL DEFAULT 0,
        streak_epoch INTEGER NOT NULL DEFAULT 0,
        active_epoch INTEGER NOT NULL DEFAULT 0,
        auto_rollback_armed BOOLEAN NOT NULL DEFAULT FALSE,
        last_evaluation_json TEXT,
        last_rollback_json TEXT,
        drift_ref_frozen BOOLEAN NOT NULL DEFAULT FALSE,
        drift_ref_json TEXT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS hw6_entry_journal (
        stream_name TEXT NOT NULL,
        entry_id TEXT NOT NULL,
        entry_ms BIGINT NOT NULL,
        entry_seq BIGINT NOT NULL,
        outcome TEXT NOT NULL,
        PRIMARY KEY (stream_name, entry_id)
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_hw6_entry_journal_order
    ON hw6_entry_journal (stream_name, entry_ms, entry_seq)
    """,
    """
    CREATE TABLE IF NOT EXISTS hw6_events_registry (
        event_id TEXT PRIMARY KEY,
        zone_id INTEGER NOT NULL,
        event_date TEXT NOT NULL,
        trip_count INTEGER NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS hw6_daily_zone (
        zone_id INTEGER NOT NULL,
        event_date TEXT NOT NULL,
        slice_name TEXT NOT NULL,
        week_start TEXT NOT NULL,
        trip_count INTEGER NOT NULL,
        first_event_id TEXT NOT NULL,
        PRIMARY KEY (zone_id, event_date)
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_hw6_daily_zone_slice_week
    ON hw6_daily_zone (slice_name, week_start)
    """,
    """
    CREATE TABLE IF NOT EXISTS hw6_rejections (
        seq BIGSERIAL PRIMARY KEY,
        entry_id TEXT NOT NULL,
        entry_ms BIGINT NOT NULL,
        entry_seq BIGINT NOT NULL,
        kind TEXT NOT NULL,
        reason TEXT NOT NULL,
        event_id TEXT,
        request_id TEXT,
        detail TEXT,
        at TEXT NOT NULL
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_hw6_rejections_sort
    ON hw6_rejections (entry_ms DESC, entry_seq DESC, kind ASC)
    """,
    """
    CREATE TABLE IF NOT EXISTS hw6_batches (
        batch_id TEXT PRIMARY KEY,
        model_name TEXT NOT NULL,
        model_version TEXT NOT NULL,
        created_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS hw6_request_choices (
        request_id TEXT PRIMARY KEY,
        entry_id TEXT NOT NULL,
        batch_id TEXT,
        slice TEXT NOT NULL,
        as_of TEXT NOT NULL,
        educational_now TEXT NOT NULL,
        features_json TEXT NOT NULL,
        model_name TEXT,
        model_version TEXT,
        choice_epoch INTEGER,
        failed_recorded BOOLEAN NOT NULL DEFAULT FALSE,
        completed BOOLEAN NOT NULL DEFAULT FALSE,
        created_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS hw6_forecasts (
        request_id TEXT PRIMARY KEY,
        slice TEXT NOT NULL,
        target_week_start TEXT NOT NULL,
        target_week_end TEXT NOT NULL,
        status TEXT NOT NULL,
        value DOUBLE PRECISION NOT NULL,
        model_name TEXT NOT NULL,
        model_version TEXT NOT NULL,
        educational_now TEXT NOT NULL,
        created_at TEXT NOT NULL
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_hw6_forecasts_version_week
    ON hw6_forecasts (model_name, model_version, target_week_start)
    """,
    """
    CREATE TABLE IF NOT EXISTS hw6_evaluations (
        evaluation_id TEXT PRIMARY KEY,
        payload_json TEXT NOT NULL,
        model_name TEXT NOT NULL,
        candidate_version TEXT NOT NULL,
        active_model_name TEXT NOT NULL,
        active_version TEXT NOT NULL,
        state_id TEXT NOT NULL,
        delta DOUBLE PRECISION NOT NULL,
        candidate_hash TEXT NOT NULL,
        active_hash TEXT NOT NULL,
        validation_hash TEXT NOT NULL,
        decision TEXT NOT NULL,
        mae_candidate DOUBLE PRECISION,
        mae_active DOUBLE PRECISION,
        reason TEXT,
        response_json TEXT NOT NULL,
        created_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS hw6_activations (
        activation_id TEXT PRIMARY KEY,
        payload_json TEXT NOT NULL,
        response_json TEXT NOT NULL,
        created_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS hw6_rollbacks (
        rollback_id TEXT PRIMARY KEY,
        payload_json TEXT NOT NULL,
        response_json TEXT NOT NULL,
        created_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS hw6_alerts (
        seq BIGSERIAL PRIMARY KEY,
        id TEXT UNIQUE NOT NULL,
        kind TEXT NOT NULL,
        severity TEXT NOT NULL,
        reason TEXT NOT NULL,
        opened_at TEXT NOT NULL,
        status TEXT NOT NULL,
        acked_at TEXT,
        conflict_cursor INTEGER
    )
    """,
]


def ensure_schema(input_dir: str | Path | None = None) -> None:
    req = load_request_config(input_dir)
    obs_from = req["observed_from"]
    for attempt in range(30):
        try:
            conn = get_db_conn()
            try:
                cur = conn.cursor()
                cur.execute("SELECT pg_advisory_lock(606060)")
                for stmt in SCHEMA_SQL:
                    cur.execute(stmt)
                cur.execute(
                    """
                    INSERT INTO hw6_state (id, now_date, closed_until)
                    VALUES (1, %s, %s)
                    ON CONFLICT (id) DO NOTHING
                    """,
                    (obs_from, obs_from),
                )
                cur.execute("SELECT pg_advisory_unlock(606060)")
                conn.commit()
                return
            finally:
                conn.close()
        except Exception:
            if attempt == 29:
                raise
            time.sleep(1.0)


def http_json(
    method: str,
    url: str,
    body: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    timeout: float = 10.0,
) -> tuple[int, Any]:
    data = None
    req_headers = {"Accept": "application/json"}
    if headers:
        req_headers.update(headers)
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        req_headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=req_headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            try:
                return resp.status, json.loads(raw) if raw else {}
            except ValueError:
                return resp.status, raw
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", errors="replace")
        try:
            return e.code, json.loads(raw) if raw else {}
        except ValueError:
            return e.code, raw


class JsonHandlerBase(BaseHTTPRequestHandler):
    def log_message(self, format: str, *args: Any) -> None:
        pass

    def read_json_body(self, allow_empty: bool = False) -> tuple[Any | None, str | None]:
        length = int(self.headers.get("Content-Length") or 0)
        if length == 0:
            return ({}, None) if allow_empty else (None, "empty body")
        raw = self.rfile.read(length)
        try:
            obj = json.loads(raw.decode("utf-8"))
        except Exception:
            return None, "malformed json"
        return obj, None

    def send_json(self, status: int, payload: Any) -> None:
        raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def send_text(self, status: int, text: str, content_type: str = "text/plain; version=0.0.4; charset=utf-8") -> None:
        raw = text.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def send_error_json(self, status: int, code: str, message: str) -> None:
        self.send_json(status, {"error": {"code": code, "message": message}})


def run_http_server(host: str, port: int, handler_cls: type[BaseHTTPRequestHandler]) -> ThreadingHTTPServer:
    server = ThreadingHTTPServer((host, port), handler_cls)
    server.daemon_threads = True
    return server


def verify_model_dir(model_dir: Path) -> tuple[bool, dict[str, Any] | None, str]:
    manifest_path = model_dir / "manifest.json"
    schema_path = model_dir / "schema.json"
    if not manifest_path.is_file() or not schema_path.is_file():
        return False, None, "missing manifest.json or schema.json"
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except Exception as exc:
        return False, None, f"invalid manifest.json: {exc}"
    files = manifest.get("files")
    if not isinstance(files, dict) or len(files) < 2 or "schema.json" not in files:
        return False, None, "manifest.json files invalid"
    for fname, meta in files.items():
        fpath = model_dir / fname
        if not fpath.is_file():
            return False, None, f"missing artifact file {fname}"
        actual_sha = sha256_file(fpath)
        if actual_sha != meta.get("sha256"):
            return False, None, f"sha256 mismatch for {fname}"
        if "bytes" in meta and fpath.stat().st_size != meta["bytes"]:
            return False, None, f"size mismatch for {fname}"
    return True, manifest, "ok"


def model_bundle_hash(model_dir: Path) -> str:
    manifest_path = model_dir / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    items = []
    for fname in sorted(manifest.get("files", {}).keys()):
        fpath = model_dir / fname
        items.append((fname, sha256_file(fpath)))
    items.append(("manifest.json", sha256_file(manifest_path)))
    return hashlib.sha256(json.dumps(items).encode("utf-8")).hexdigest()
