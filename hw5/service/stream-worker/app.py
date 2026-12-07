from __future__ import annotations

import json
import os
import re
import threading
import time
import uuid
from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_EVEN
from typing import Any

import httpx
import psycopg2
import redis
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

POSTGRES_DSN = os.environ.get("POSTGRES_DSN", "postgresql://airflow:airflow@postgres:5432/airflow")
REDIS_URL = os.environ.get("REDIS_URL", "redis://redis:6379/0")
MODEL_SERVICE_URL = os.environ.get("MODEL_SERVICE_URL", "http://model-service:8082")
MONITOR_URL = os.environ.get("MONITOR_URL", "http://monitor:8084")

EVENTS_STREAM = "hw5:events"
REQUESTS_STREAM = "hw5:requests"
CONSUMER_GROUP = "hw5-workers"
CONSUMER_NAME = f"worker-{uuid.uuid4().hex[:12]}"

EVENT_FIELDS = frozenset({
    "event_id",
    "invoice_id",
    "stock_code",
    "description",
    "quantity",
    "invoice_at",
    "unit_price",
    "customer_id",
    "country",
})
REQUEST_FIELDS = frozenset({"request_id", "client_id", "as_of"})
VALID_PAUSE_POINTS = frozenset({
    "after_receive",
    "after_state_write",
    "after_choice_write",
    "after_result_write_before_ack",
})
_DEC_RE = re.compile(r"^-?\d+(?:\.\d+)?$")


def _utc_now_str() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _err(status_code: int, code: str, message: str) -> JSONResponse:
    return JSONResponse(status_code=status_code, content={"error": {"code": code, "message": message}})


def _parse_entry_id(entry_id: str) -> tuple[int, int]:
    ms_s, _, seq_s = (entry_id or "0-0").partition("-")
    return int(ms_s), int(seq_s or "0")


def _parse_date(val: Any) -> date | None:
    if not isinstance(val, str):
        return None
    try:
        dt = datetime.strptime(val, "%Y-%m-%d")
        if dt.strftime("%Y-%m-%d") != val:
            return None
        return dt.date()
    except ValueError:
        return None


def _get_conn():
    return psycopg2.connect(POSTGRES_DSN)


def _get_redis() -> redis.Redis:
    return redis.Redis.from_url(REDIS_URL, decode_responses=True)


class PauseController:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._event = threading.Event()
        self._event.set()
        self.armed: bool = False
        self.point: str | None = None
        self.kind: str | None = None
        self.paused_at: str | None = None
        self.detail: dict[str, Any] | None = None

    def arm(self, point: str, kind: str | None) -> dict[str, Any]:
        with self._lock:
            self.armed = True
            self.point = point
            self.kind = kind
            self.paused_at = None
            self.detail = None
            self._event.set()
            return {"armed": True, "kind": self.kind}

    def status(self) -> dict[str, Any]:
        with self._lock:
            return {
                "armed": self.armed,
                "kind": self.kind,
                "paused_at": self.paused_at,
                "detail": self.detail,
            }

    def resume(self) -> None:
        with self._lock:
            self.paused_at = None
            self.detail = None
            self._event.set()

    def check_and_pause(self, point: str, kind: str, detail: dict[str, Any]) -> None:
        should_wait = False
        with self._lock:
            if self.armed and self.point == point:
                if point != "after_receive" or self.kind == kind:
                    self.armed = False
                    self.point = None
                    self.paused_at = _utc_now_str()
                    self.detail = detail
                    self._event.clear()
                    should_wait = True
        if should_wait:
            self._event.wait()

    def wait_if_paused(self) -> None:
        self._event.wait()


_pause = PauseController()
_stop_event = threading.Event()
_worker_thread: threading.Thread | None = None


def _ensure_groups(r: redis.Redis) -> None:
    for stream in (EVENTS_STREAM, REQUESTS_STREAM):
        try:
            r.xgroup_create(stream, CONSUMER_GROUP, id="0", mkstream=True)
        except redis.ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise


def _validate_event(raw_payload: str) -> tuple[dict[str, Any] | None, str | None]:
    try:
        obj = json.loads(raw_payload)
    except Exception:
        return None, None
    if not isinstance(obj, dict):
        return None, None
    logical_id = obj.get("event_id") if isinstance(obj.get("event_id"), str) else ""
    if set(obj.keys()) != EVENT_FIELDS:
        return None, logical_id
    for k in ("event_id", "invoice_id", "stock_code", "description", "customer_id", "country"):
        if not isinstance(obj[k], str):
            return None, logical_id
    if not obj["event_id"] or not obj["invoice_id"]:
        return None, logical_id
    qty = obj["quantity"]
    if isinstance(qty, bool) or not isinstance(qty, int):
        return None, logical_id
    price_raw = obj["unit_price"]
    if not isinstance(price_raw, str) or not _DEC_RE.fullmatch(price_raw):
        return None, logical_id
    try:
        price_dec = Decimal(price_raw)
        if not price_dec.is_finite():
            return None, logical_id
    except InvalidOperation:
        return None, logical_id
    inv_at_raw = obj["invoice_at"]
    if not isinstance(inv_at_raw, str):
        return None, logical_id
    try:
        inv_dt = datetime.strptime(inv_at_raw, "%Y-%m-%dT%H:%M:%S")
        if inv_dt.strftime("%Y-%m-%dT%H:%M:%S") != inv_at_raw:
            return None, logical_id
    except ValueError:
        return None, logical_id

    norm_price = "0" if price_dec == 0 else format(price_dec.normalize(), "f")
    canonical = json.dumps(
        {
            "event_id": obj["event_id"],
            "invoice_id": obj["invoice_id"],
            "stock_code": obj["stock_code"],
            "description": obj["description"],
            "quantity": qty,
            "invoice_at": inv_at_raw,
            "unit_price": norm_price,
            "customer_id": obj["customer_id"],
            "country": obj["country"],
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    return {
        "event_id": obj["event_id"],
        "invoice_id": obj["invoice_id"],
        "stock_code": obj["stock_code"],
        "description": obj["description"],
        "quantity": qty,
        "invoice_at": inv_dt,
        "invoice_day": inv_dt.date(),
        "unit_price": price_dec.quantize(Decimal("0.000001"), rounding=ROUND_HALF_EVEN),
        "customer_id": obj["customer_id"],
        "country": obj["country"],
        "canonical_payload": canonical,
    }, obj["event_id"]


def _validate_request(raw_payload: str) -> tuple[dict[str, Any] | None, str | None]:
    try:
        obj = json.loads(raw_payload)
    except Exception:
        return None, None
    if not isinstance(obj, dict):
        return None, None
    logical_id = obj.get("request_id") if isinstance(obj.get("request_id"), str) else ""
    if set(obj.keys()) != REQUEST_FIELDS:
        return None, logical_id
    if not isinstance(obj["request_id"], str) or not obj["request_id"]:
        return None, logical_id
    if not isinstance(obj["client_id"], str) or not obj["client_id"]:
        return None, logical_id
    as_of_d = _parse_date(obj["as_of"])
    if as_of_d is None:
        return None, logical_id
    canonical = json.dumps(
        {
            "request_id": obj["request_id"],
            "client_id": obj["client_id"],
            "as_of": obj["as_of"],
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    return {
        "request_id": obj["request_id"],
        "client_id": obj["client_id"],
        "as_of": as_of_d,
        "as_of_str": obj["as_of"],
        "canonical_payload": canonical,
    }, obj["request_id"]


def _compute_features(cur, client_id: str, as_of_d: date) -> tuple[str, dict[str, Any] | None]:
    cur.execute(
        """
        SELECT invoice_id, stock_code, quantity, unit_price, invoice_day, row_kind
        FROM hw5.events
        WHERE customer_id = %s AND is_attributed = TRUE AND invoice_day < %s;
        """,
        (client_id, as_of_d),
    )
    rows = cur.fetchall()
    if not rows:
        return "no_history", None

    win90 = as_of_d - timedelta(days=90)
    win30 = as_of_d - timedelta(days=30)

    purch_inv_90: set[str] = set()
    cancel_inv_90: set[str] = set()
    stock_90: set[str] = set()
    total_90 = Decimal("0")
    purch_inv_30: set[str] = set()
    total_30 = Decimal("0")
    last_purch_day: date | None = None

    for inv_id, stock_code, qty, unit_price, inv_day, row_kind in rows:
        if row_kind == "purchase":
            if last_purch_day is None or inv_day > last_purch_day:
                last_purch_day = inv_day
            if inv_day >= win90:
                purch_inv_90.add(inv_id)
                stock_90.add(stock_code)
                amt = Decimal(qty) * Decimal(str(unit_price))
                total_90 += amt
                if inv_day >= win30:
                    purch_inv_30.add(inv_id)
                    total_30 += amt
        elif row_kind == "cancellation":
            if inv_day >= win90:
                cancel_inv_90.add(inv_id)

    if not purch_inv_90:
        return "no_history", None

    oc90 = len(purch_inv_90)
    total_90_q = total_90.quantize(Decimal("0.000001"), rounding=ROUND_HALF_EVEN)
    avg_90_q = (total_90_q / Decimal(oc90)).quantize(Decimal("0.01"), rounding=ROUND_HALF_EVEN)
    days_since = (as_of_d - last_purch_day).days if last_purch_day is not None else -1
    denom = oc90 + len(cancel_inv_90)
    ret_rate = (
        (Decimal(len(cancel_inv_90)) / Decimal(denom)).quantize(Decimal("0.000001"), rounding=ROUND_HALF_EVEN)
        if denom > 0
        else Decimal("0.000000")
    )
    oc30 = len(purch_inv_30)
    total_30_q = total_30.quantize(Decimal("0.000001"), rounding=ROUND_HALF_EVEN)

    features = {
        "order_count_90d": oc90,
        "total_amount_90d": f"{total_90_q:.6f}",
        "average_order_amount_90d": f"{avg_90_q:.2f}",
        "days_since_last_order": days_since,
        "distinct_stock_codes_90d": len(stock_90),
        "return_rate_90d": f"{ret_rate:.6f}",
        "order_count_30d": oc30,
        "total_amount_30d": f"{total_30_q:.6f}",
    }
    return "ok", features


def _process_event(r: redis.Redis, entry_id: str, fields: dict[str, str]) -> None:
    raw_payload = fields.get("payload", "")
    parsed, logical_id = _validate_event(raw_payload)
    _pause.check_and_pause("after_receive", "event", {"id": entry_id, "event_id": logical_id or ""})

    ms, seq = _parse_entry_id(entry_id)
    conn = _get_conn()
    accepted = False
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT outcome FROM hw5.stream_entries WHERE stream = %s AND entry_id = %s;",
                    (EVENTS_STREAM, entry_id),
                )
                if cur.fetchone():
                    r.xack(EVENTS_STREAM, CONSUMER_GROUP, entry_id)
                    return

                if parsed is None:
                    cur.execute(
                        "INSERT INTO hw5.stream_entries (stream, entry_id, entry_ms, entry_seq, outcome) VALUES (%s, %s, %s, %s, 'invalid_event');",
                        (EVENTS_STREAM, entry_id, ms, seq),
                    )
                    cur.execute(
                        "INSERT INTO hw5.rejections (id, kind, reason) VALUES (%s, 'event', 'invalid_event');",
                        (entry_id,),
                    )
                    cur.execute(
                        "UPDATE hw5.meta SET received_total = received_total + 1, invalid_events = invalid_events + 1, window_received = window_received + 1, window_invalid_events = window_invalid_events + 1 WHERE id = 1;"
                    )
                else:
                    cur.execute(
                        "SELECT canonical_payload FROM hw5.events WHERE event_id = %s;",
                        (parsed["event_id"],),
                    )
                    existing = cur.fetchone()
                    if existing is not None:
                        if existing[0] == parsed["canonical_payload"]:
                            cur.execute(
                                "INSERT INTO hw5.stream_entries (stream, entry_id, entry_ms, entry_seq, outcome) VALUES (%s, %s, %s, %s, 'duplicate');",
                                (EVENTS_STREAM, entry_id, ms, seq),
                            )
                            cur.execute(
                                "UPDATE hw5.meta SET received_total = received_total + 1, duplicates = duplicates + 1, window_received = window_received + 1 WHERE id = 1;"
                            )
                        else:
                            cur.execute(
                                "INSERT INTO hw5.stream_entries (stream, entry_id, entry_ms, entry_seq, outcome) VALUES (%s, %s, %s, %s, 'conflict');",
                                (EVENTS_STREAM, entry_id, ms, seq),
                            )
                            cur.execute(
                                "INSERT INTO hw5.rejections (id, kind, reason) VALUES (%s, 'event', 'conflict');",
                                (entry_id,),
                            )
                            cur.execute(
                                "UPDATE hw5.meta SET received_total = received_total + 1, conflicts = conflicts + 1, window_received = window_received + 1 WHERE id = 1;"
                            )
                    else:
                        cur.execute("SELECT closed_until FROM hw5.meta WHERE id = 1;")
                        closed_until = cur.fetchone()[0]
                        if parsed["invoice_day"] < closed_until:
                            cur.execute(
                                "INSERT INTO hw5.stream_entries (stream, entry_id, entry_ms, entry_seq, outcome) VALUES (%s, %s, %s, %s, 'closed_past');",
                                (EVENTS_STREAM, entry_id, ms, seq),
                            )
                            cur.execute(
                                "INSERT INTO hw5.rejections (id, kind, reason) VALUES (%s, 'event', 'closed_past');",
                                (entry_id,),
                            )
                            cur.execute(
                                "UPDATE hw5.meta SET received_total = received_total + 1, closed_past_rejected = closed_past_rejected + 1, window_received = window_received + 1 WHERE id = 1;"
                            )
                        else:
                            inv_id = parsed["invoice_id"]
                            qty = parsed["quantity"]
                            price = parsed["unit_price"]
                            is_cancel = inv_id.upper().startswith("C")
                            if (not is_cancel) and qty > 0 and price > 0:
                                row_kind = "purchase"
                            elif is_cancel and qty != 0 and price != 0:
                                row_kind = "cancellation"
                            else:
                                row_kind = "other"
                            is_attr = parsed["customer_id"] != ""
                            cur.execute(
                                """
                                INSERT INTO hw5.events (
                                    event_id, canonical_payload, customer_id, invoice_id, stock_code,
                                    quantity, unit_price, invoice_at, invoice_day, row_kind,
                                    is_attributed, stream_entry_id
                                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s);
                                """,
                                (
                                    parsed["event_id"],
                                    parsed["canonical_payload"],
                                    parsed["customer_id"] if is_attr else None,
                                    inv_id,
                                    parsed["stock_code"],
                                    qty,
                                    price,
                                    parsed["invoice_at"],
                                    parsed["invoice_day"],
                                    row_kind,
                                    is_attr,
                                    entry_id,
                                ),
                            )
                            cur.execute(
                                "INSERT INTO hw5.stream_entries (stream, entry_id, entry_ms, entry_seq, outcome) VALUES (%s, %s, %s, %s, 'accepted');",
                                (EVENTS_STREAM, entry_id, ms, seq),
                            )
                            if is_attr:
                                non_p = 1 if row_kind == "other" else 0
                                canc = 1 if row_kind == "cancellation" else 0
                                cur.execute(
                                    """
                                    UPDATE hw5.meta
                                    SET received_total = received_total + 1,
                                        attributed_new = attributed_new + 1,
                                        non_purchase_rows = non_purchase_rows + %s,
                                        cancellations = cancellations + %s,
                                        window_received = window_received + 1
                                    WHERE id = 1;
                                    """,
                                    (non_p, canc),
                                )
                            else:
                                cur.execute(
                                    """
                                    UPDATE hw5.meta
                                    SET received_total = received_total + 1,
                                        unattributed = unattributed + 1,
                                        window_received = window_received + 1
                                    WHERE id = 1;
                                    """
                                )
                            accepted = True
    finally:
        conn.close()

    if accepted:
        _pause.check_and_pause("after_state_write", "event", {"id": entry_id, "event_id": parsed["event_id"]})
    r.xack(EVENTS_STREAM, CONSUMER_GROUP, entry_id)


def _complete_ok_choice(r: redis.Redis, request_id: str) -> None:
    conn = _get_conn()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT client_id, as_of, educational_now, features_json,
                           model_name, model_version, stream_entry_id, completed
                    FROM hw5.request_choices
                    WHERE request_id = %s
                    FOR UPDATE;
                    """,
                    (request_id,),
                )
                row = cur.fetchone()
                if not row:
                    return
                client_id, as_of_d, edu_now, feat_json, m_name, m_ver, entry_id, completed = row
                if completed:
                    ms, seq = _parse_entry_id(entry_id)
                    cur.execute(
                        "INSERT INTO hw5.stream_entries (stream, entry_id, entry_ms, entry_seq, outcome) VALUES (%s, %s, %s, %s, 'ok') ON CONFLICT DO NOTHING;",
                        (REQUESTS_STREAM, entry_id, ms, seq),
                    )
                    r.xack(REQUESTS_STREAM, CONSUMER_GROUP, entry_id)
                    return

                if m_name is None or m_ver is None:
                    cur.execute("SELECT model_name, model_version FROM hw4.active_model ORDER BY id DESC LIMIT 1;")
                    active = cur.fetchone()
                    if not active:
                        return
                    m_name, m_ver = str(active[0]), str(active[1])
                    cur.execute(
                        "UPDATE hw5.request_choices SET model_name = %s, model_version = %s WHERE request_id = %s;",
                        (m_name, m_ver, request_id),
                    )
    finally:
        conn.close()

    _pause.check_and_pause("after_choice_write", "request", {"id": entry_id, "request_id": request_id})

    features = json.loads(feat_json)
    try:
        with httpx.Client(timeout=3.0) as client:
            resp = client.post(
                f"{MODEL_SERVICE_URL}/predict",
                json={"model_name": m_name, "model_version": m_ver, "features": features},
            )
        if resp.status_code != 200:
            return
        prob = float(resp.json()["probability"])
    except Exception:
        return

    ms, seq = _parse_entry_id(entry_id)
    now_ts = datetime.now(timezone.utc)
    conn = _get_conn()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO hw5.predictions (
                        request_id, client_id, as_of, status, features_json,
                        model_name, model_version, probability, educational_now, created_at
                    ) VALUES (%s, %s, %s, 'ok', %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (request_id) DO NOTHING;
                    """,
                    (request_id, client_id, as_of_d, feat_json, m_name, m_ver, prob, edu_now, now_ts),
                )
                inserted = cur.rowcount > 0
                cur.execute("UPDATE hw5.request_choices SET completed = TRUE WHERE request_id = %s;", (request_id,))
                cur.execute(
                    "INSERT INTO hw5.stream_entries (stream, entry_id, entry_ms, entry_seq, outcome) VALUES (%s, %s, %s, %s, 'ok') ON CONFLICT DO NOTHING;",
                    (REQUESTS_STREAM, entry_id, ms, seq),
                )
                if inserted:
                    cur.execute("UPDATE hw5.meta SET predictions_written = predictions_written + 1 WHERE id = 1;")
    finally:
        conn.close()

    _pause.check_and_pause("after_result_write_before_ack", "request", {"id": entry_id, "request_id": request_id})
    r.xack(REQUESTS_STREAM, CONSUMER_GROUP, entry_id)


def _process_request(r: redis.Redis, entry_id: str, fields: dict[str, str]) -> None:
    raw_payload = fields.get("payload", "")
    parsed, logical_id = _validate_request(raw_payload)
    _pause.check_and_pause("after_receive", "request", {"id": entry_id, "request_id": logical_id or ""})

    ms, seq = _parse_entry_id(entry_id)
    conn = _get_conn()
    need_complete_ok: str | None = None
    wrote_no_history = False
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT outcome FROM hw5.stream_entries WHERE stream = %s AND entry_id = %s;",
                    (REQUESTS_STREAM, entry_id),
                )
                if cur.fetchone():
                    r.xack(REQUESTS_STREAM, CONSUMER_GROUP, entry_id)
                    return

                if parsed is None:
                    cur.execute(
                        "INSERT INTO hw5.stream_entries (stream, entry_id, entry_ms, entry_seq, outcome) VALUES (%s, %s, %s, %s, 'invalid_request');",
                        (REQUESTS_STREAM, entry_id, ms, seq),
                    )
                    cur.execute(
                        "INSERT INTO hw5.rejections (id, kind, reason) VALUES (%s, 'request', 'invalid_request');",
                        (entry_id,),
                    )
                    cur.execute("UPDATE hw5.meta SET requests_invalid = requests_invalid + 1 WHERE id = 1;")
                else:
                    req_id = parsed["request_id"]
                    cur.execute(
                        "SELECT canonical_payload, stream_entry_id, outcome_kind, completed FROM hw5.request_choices WHERE request_id = %s;",
                        (req_id,),
                    )
                    existing = cur.fetchone()
                    if existing is not None:
                        ex_payload, ex_entry_id, ex_kind, ex_completed = existing
                        if ex_payload != parsed["canonical_payload"]:
                            cur.execute(
                                "INSERT INTO hw5.stream_entries (stream, entry_id, entry_ms, entry_seq, outcome) VALUES (%s, %s, %s, %s, 'conflict');",
                                (REQUESTS_STREAM, entry_id, ms, seq),
                            )
                            cur.execute(
                                "INSERT INTO hw5.rejections (id, kind, reason) VALUES (%s, 'request', 'conflict');",
                                (entry_id,),
                            )
                            cur.execute("UPDATE hw5.meta SET requests_conflict = requests_conflict + 1 WHERE id = 1;")
                        elif ex_entry_id != entry_id:
                            cur.execute(
                                "INSERT INTO hw5.stream_entries (stream, entry_id, entry_ms, entry_seq, outcome) VALUES (%s, %s, %s, %s, 'duplicate');",
                                (REQUESTS_STREAM, entry_id, ms, seq),
                            )
                        else:
                            if ex_completed:
                                cur.execute(
                                    "INSERT INTO hw5.stream_entries (stream, entry_id, entry_ms, entry_seq, outcome) VALUES (%s, %s, %s, %s, %s) ON CONFLICT DO NOTHING;",
                                    (REQUESTS_STREAM, entry_id, ms, seq, ex_kind),
                                )
                            else:
                                need_complete_ok = req_id
                    else:
                        cur.execute("SELECT now_date FROM hw5.meta WHERE id = 1;")
                        now_d = cur.fetchone()[0]
                        if parsed["as_of"] != now_d:
                            cur.execute(
                                "INSERT INTO hw5.stream_entries (stream, entry_id, entry_ms, entry_seq, outcome) VALUES (%s, %s, %s, %s, 'invalid_request');",
                                (REQUESTS_STREAM, entry_id, ms, seq),
                            )
                            cur.execute(
                                "INSERT INTO hw5.rejections (id, kind, reason) VALUES (%s, 'request', 'invalid_request');",
                                (entry_id,),
                            )
                            cur.execute("UPDATE hw5.meta SET requests_invalid = requests_invalid + 1 WHERE id = 1;")
                        else:
                            outcome_kind, features = _compute_features(cur, parsed["client_id"], parsed["as_of"])
                            if outcome_kind == "no_history":
                                now_ts = datetime.now(timezone.utc)
                                cur.execute(
                                    """
                                    INSERT INTO hw5.request_choices (
                                        request_id, canonical_payload, client_id, as_of, educational_now,
                                        outcome_kind, features_json, model_name, model_version,
                                        stream_entry_id, completed
                                    ) VALUES (%s, %s, %s, %s, %s, 'no_history', NULL, NULL, NULL, %s, TRUE);
                                    """,
                                    (req_id, parsed["canonical_payload"], parsed["client_id"], parsed["as_of"], now_d, entry_id),
                                )
                                cur.execute(
                                    """
                                    INSERT INTO hw5.predictions (
                                        request_id, client_id, as_of, status, features_json,
                                        model_name, model_version, probability, educational_now, created_at
                                    ) VALUES (%s, %s, %s, 'no_history', NULL, NULL, NULL, NULL, %s, %s)
                                    ON CONFLICT (request_id) DO NOTHING;
                                    """,
                                    (req_id, parsed["client_id"], parsed["as_of"], now_d, now_ts),
                                )
                                cur.execute(
                                    "INSERT INTO hw5.stream_entries (stream, entry_id, entry_ms, entry_seq, outcome) VALUES (%s, %s, %s, %s, 'no_history');",
                                    (REQUESTS_STREAM, entry_id, ms, seq),
                                )
                                cur.execute("UPDATE hw5.meta SET predictions_written = predictions_written + 1 WHERE id = 1;")
                                wrote_no_history = True
                            else:
                                cur.execute("SELECT model_name, model_version FROM hw4.active_model ORDER BY id DESC LIMIT 1;")
                                active = cur.fetchone()
                                m_name = str(active[0]) if active else None
                                m_ver = str(active[1]) if active else None
                                feat_json = json.dumps(features, separators=(",", ":"))
                                cur.execute(
                                    """
                                    INSERT INTO hw5.request_choices (
                                        request_id, canonical_payload, client_id, as_of, educational_now,
                                        outcome_kind, features_json, model_name, model_version,
                                        stream_entry_id, completed
                                    ) VALUES (%s, %s, %s, %s, %s, 'ok', %s, %s, %s, %s, FALSE);
                                    """,
                                    (
                                        req_id,
                                        parsed["canonical_payload"],
                                        parsed["client_id"],
                                        parsed["as_of"],
                                        now_d,
                                        feat_json,
                                        m_name,
                                        m_ver,
                                        entry_id,
                                    ),
                                )
                                need_complete_ok = req_id
    finally:
        conn.close()

    if need_complete_ok is not None:
        _complete_ok_choice(r, need_complete_ok)
        return

    if wrote_no_history:
        _pause.check_and_pause("after_result_write_before_ack", "request", {"id": entry_id, "request_id": parsed["request_id"]})
    r.xack(REQUESTS_STREAM, CONSUMER_GROUP, entry_id)


def _reclaim_pending(r: redis.Redis, stream: str) -> list[tuple[str, dict[str, str]]]:
    claimed: list[tuple[str, dict[str, str]]] = []
    start_id = "0-0"
    while True:
        res = r.xautoclaim(stream, CONSUMER_GROUP, CONSUMER_NAME, min_idle_time=0, start_id=start_id, count=100)
        next_start, entries = res[0], res[1]
        for eid, fields in entries:
            if fields is not None:
                claimed.append((eid, fields))
        if next_start == "0-0" or not entries:
            break
        start_id = next_start
    claimed.sort(key=lambda item: _parse_entry_id(item[0]))
    return claimed


def _retry_pending_choices(r: redis.Redis) -> None:
    conn = _get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT request_id FROM hw5.request_choices WHERE completed = FALSE ORDER BY created_at ASC;"
            )
            pending_ids = [row[0] for row in cur.fetchall()]
    finally:
        conn.close()

    for req_id in pending_ids:
        if _stop_event.is_set():
            return
        _pause.wait_if_paused()
        _complete_ok_choice(r, req_id)


def _worker_loop() -> None:
    r = _get_redis()
    while not _stop_event.is_set():
        try:
            _ensure_groups(r)
            break
        except Exception:
            time.sleep(1.0)

    # Initial recovery of pending entries from any previous consumer
    while not _stop_event.is_set():
        try:
            for eid, fields in _reclaim_pending(r, EVENTS_STREAM):
                _pause.wait_if_paused()
                _process_event(r, eid, fields)
            for eid, fields in _reclaim_pending(r, REQUESTS_STREAM):
                _pause.wait_if_paused()
                _process_request(r, eid, fields)
            break
        except Exception:
            time.sleep(0.5)

    last_retry = 0.0
    while not _stop_event.is_set():
        try:
            _pause.wait_if_paused()
            got_work = False

            ev_res = r.xreadgroup(CONSUMER_GROUP, CONSUMER_NAME, {EVENTS_STREAM: ">"}, count=50, block=50)
            if ev_res:
                got_work = True
                for _, entries in ev_res:
                    for eid, fields in entries:
                        _pause.wait_if_paused()
                        _process_event(r, eid, fields)

            req_res = r.xreadgroup(CONSUMER_GROUP, CONSUMER_NAME, {REQUESTS_STREAM: ">"}, count=50, block=50)
            if req_res:
                got_work = True
                for _, entries in req_res:
                    for eid, fields in entries:
                        _pause.wait_if_paused()
                        _process_request(r, eid, fields)

            now_mono = time.monotonic()
            if now_mono - last_retry >= 0.3:
                last_retry = now_mono
                _retry_pending_choices(r)

            if not got_work:
                time.sleep(0.05)
        except Exception:
            time.sleep(0.5)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _worker_thread
    _stop_event.clear()
    _worker_thread = threading.Thread(target=_worker_loop, daemon=True)
    _worker_thread.start()
    yield
    _stop_event.set()
    _pause.resume()


app = FastAPI(title="hw5-stream-worker", lifespan=lifespan)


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


@app.post("/admin/time")
async def set_time(request: Request):
    try:
        payload = await request.json()
    except Exception:
        return _err(400, "invalid_request", "Malformed JSON body")
    if not isinstance(payload, dict):
        return _err(400, "invalid_request", "Body must be JSON object")

    new_now = _parse_date(payload.get("now"))
    new_closed = _parse_date(payload.get("closed_until"))
    if new_now is None or new_closed is None:
        return _err(400, "invalid_request", "now and closed_until must be YYYY-MM-DD")

    conn = _get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT now_date, closed_until, observed_until FROM hw5.meta WHERE id = 1;")
            old_now, old_closed, obs_until = cur.fetchone()
    finally:
        conn.close()

    if new_now < old_now or new_closed < old_closed:
        return _err(400, "invalid_request", "now and closed_until must be monotonically non-decreasing")
    if new_closed > new_now:
        return _err(400, "invalid_request", "closed_until cannot exceed now")
    if new_closed > obs_until:
        return _err(400, "invalid_request", "closed_until cannot exceed observed_until")

    changed = (new_now != old_now) or (new_closed != old_closed)
    if changed:
        try:
            async with httpx.AsyncClient(timeout=15.0) as client:
                await client.post(f"{MONITOR_URL}/internal/eval_input_quality")
        except Exception:
            pass

        conn = _get_conn()
        try:
            with conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        UPDATE hw5.meta
                        SET now_date = %s,
                            closed_until = %s,
                            window_received = 0,
                            window_invalid_events = 0
                        WHERE id = 1;
                        """,
                        (new_now, new_closed),
                    )
        finally:
            conn.close()

        try:
            async with httpx.AsyncClient(timeout=15.0) as client:
                await client.post(f"{MONITOR_URL}/internal/eval_alerts")
        except Exception:
            pass

    return {"now": new_now.isoformat(), "closed_until": new_closed.isoformat()}


def _continuous_frontier(r: redis.Redis, cur, stream: str) -> tuple[int, str]:
    try:
        summary = r.xpending(stream, CONSUMER_GROUP)
        pending_count = int(summary["pending"]) if isinstance(summary, dict) else int(summary[0])
    except Exception:
        pending_count = 0

    barrier: tuple[int, int] | None = None
    if pending_count > 0:
        try:
            pending_items = r.xpending_range(stream, CONSUMER_GROUP, "-", "+", min(pending_count + 100, 10000))
            pending_ids = [item["message_id"] for item in pending_items]
            if pending_ids:
                cur.execute(
                    "SELECT entry_id FROM hw5.stream_entries WHERE stream = %s AND entry_id = ANY(%s);",
                    (stream, pending_ids),
                )
                terminal_set = {row[0] for row in cur.fetchall()}
                non_terminal = [_parse_entry_id(eid) for eid in pending_ids if eid not in terminal_set]
                if non_terminal:
                    barrier = min(non_terminal)
        except Exception:
            pass

    if barrier is not None:
        cur.execute(
            """
            SELECT entry_id
            FROM hw5.stream_entries
            WHERE stream = %s AND (entry_ms < %s OR (entry_ms = %s AND entry_seq < %s))
            ORDER BY entry_ms DESC, entry_seq DESC
            LIMIT 1;
            """,
            (stream, barrier[0], barrier[0], barrier[1]),
        )
    else:
        cur.execute(
            """
            SELECT entry_id
            FROM hw5.stream_entries
            WHERE stream = %s
            ORDER BY entry_ms DESC, entry_seq DESC
            LIMIT 1;
            """,
            (stream,),
        )
    row = cur.fetchone()
    last_id = str(row[0]) if row else "0-0"
    return pending_count, last_id


@app.get("/stream/status")
def stream_status():
    r = _get_redis()
    conn = _get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT now_date, closed_until, received_total, invalid_events, conflicts,
                       closed_past_rejected, duplicates, unattributed, attributed_new,
                       requests_invalid, requests_conflict, predictions_written
                FROM hw5.meta
                WHERE id = 1;
                """
            )
            m = cur.fetchone()
            ev_pending, last_ev_id = _continuous_frontier(r, cur, EVENTS_STREAM)
            req_pending, last_req_id = _continuous_frontier(r, cur, REQUESTS_STREAM)
    finally:
        conn.close()

    return {
        "now": m[0].isoformat(),
        "closed_until": m[1].isoformat(),
        "events_pending": ev_pending,
        "requests_pending": req_pending,
        "received_total": int(m[2]),
        "invalid_events": int(m[3]),
        "conflicts": int(m[4]),
        "closed_past_rejected": int(m[5]),
        "duplicates": int(m[6]),
        "unattributed": int(m[7]),
        "attributed_new": int(m[8]),
        "requests_invalid": int(m[9]),
        "requests_conflict": int(m[10]),
        "predictions_written": int(m[11]),
        "last_event_id": last_ev_id,
        "last_request_id": last_req_id,
    }


@app.get("/stream/rejections")
def stream_rejections(limit: int = 100):
    if limit < 1:
        limit = 1
    if limit > 10000:
        limit = 10000
    conn = _get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT id, kind, reason, at FROM hw5.rejections ORDER BY seq DESC LIMIT %s;",
                (limit,),
            )
            rows = cur.fetchall()
    finally:
        conn.close()

    items = []
    for rid, kind, reason, at_ts in rows:
        at_str = at_ts.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ") if isinstance(at_ts, datetime) else str(at_ts)
        items.append({"id": str(rid), "kind": str(kind), "reason": str(reason), "at": at_str})
    return {"rejections": items}


@app.post("/admin/pause")
async def arm_pause(request: Request):
    try:
        payload = await request.json()
    except Exception:
        return _err(400, "invalid_request", "Malformed JSON body")
    if not isinstance(payload, dict):
        return _err(400, "invalid_request", "Body must be JSON object")

    point = payload.get("point")
    if not isinstance(point, str) or point not in VALID_PAUSE_POINTS:
        return _err(400, "invalid_request", f"Invalid pause point: {point}")

    if point == "after_receive":
        kind = payload.get("kind")
        if kind not in ("event", "request"):
            return _err(400, "invalid_request", "kind must be 'event' or 'request' for after_receive")
    elif point == "after_state_write":
        kind = "event"
    else:
        kind = "request"

    return _pause.arm(point, kind)


@app.get("/admin/pause")
def get_pause():
    return _pause.status()


@app.post("/admin/resume")
async def resume_pause():
    _pause.resume()
    return {"status": "resumed"}
