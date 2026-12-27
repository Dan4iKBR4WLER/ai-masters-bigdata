from __future__ import annotations

import json
import math
import os
import threading
import time
import urllib.parse
import uuid
from datetime import date, timedelta
from pathlib import Path
from typing import Any

from hw6_app.common import (
    CONSUMER_GROUP,
    COURSE_FEATURE_ORDER,
    EVENTS_STREAM,
    PAYLOAD_FIELD,
    REQUESTS_STREAM,
    JsonHandlerBase,
    compute_course_features,
    ensure_schema,
    get_db_conn,
    get_redis_client,
    http_json,
    is_monday,
    load_policy,
    load_request_config,
    load_slices,
    parse_entry_id,
    parse_iso_date,
    run_http_server,
    utc_now_iso,
    week_monday,
)

VALID_PAUSE_POINTS = {
    "after_receive",
    "after_state_write",
    "after_choice_write",
    "after_result_write_before_ack",
}


class PauseController:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._resume_event = threading.Event()
        self._resume_event.set()
        self.point: str | None = None
        self.kind: str | None = None
        self.armed: bool = False
        self.paused_at: str | None = None
        self.detail: dict[str, Any] | None = None

    def is_armed_for(self, kind: str) -> bool:
        with self._lock:
            return self.armed and self.kind == kind

    def arm(self, point: str, kind: str | None) -> tuple[bool, dict[str, Any] | str]:
        if point not in VALID_PAUSE_POINTS:
            return False, f"unknown pause point {point}"
        if point == "after_receive":
            if kind not in ("event", "forecast"):
                return False, "after_receive requires kind 'event' or 'forecast'"
            resolved_kind = kind
        elif point == "after_state_write":
            if kind is not None and kind != "event":
                return False, "after_state_write kind must be 'event'"
            resolved_kind = "event"
        else:
            if kind is not None and kind != "forecast":
                return False, f"{point} kind must be 'forecast'"
            resolved_kind = "forecast"
        with self._lock:
            self.point = point
            self.kind = resolved_kind
            self.armed = True
            self.paused_at = None
            self.detail = None
            self._resume_event.set()
        return True, {"armed": True, "kind": resolved_kind}

    def status(self) -> dict[str, Any]:
        with self._lock:
            return {
                "armed": self.armed,
                "kind": self.kind,
                "paused_at": self.paused_at,
                "detail": self.detail,
            }

    def resume(self) -> dict[str, Any]:
        with self._lock:
            self.point = None
            self.kind = None
            self.armed = False
            self.paused_at = None
            self.detail = None
            self._resume_event.set()
        return {"resumed": True}

    def maybe_pause(self, point: str, kind: str, detail: dict[str, Any]) -> None:
        should_wait = False
        with self._lock:
            if self.armed and self.point == point and self.kind == kind:
                self.armed = False
                self.paused_at = utc_now_iso()
                self.detail = detail
                self._resume_event.clear()
                should_wait = True
        if should_wait:
            self._resume_event.wait()


def _recompute_watermark(cur, r: Any, stream_name: str) -> str:
    min_pending: tuple[int, int] | None = None
    try:
        summary = r.xpending(stream_name, CONSUMER_GROUP)
        cnt = int(summary["pending"]) if isinstance(summary, dict) else int(summary[0])
        if cnt > 0:
            min_id = summary["min"] if isinstance(summary, dict) else summary[1]
            if min_id:
                min_pending = parse_entry_id(str(min_id))
    except Exception:
        pass

    if min_pending is None:
        cur.execute(
            """
            SELECT entry_id FROM hw6_entry_journal
            WHERE stream_name = %s
            ORDER BY entry_ms DESC, entry_seq DESC
            LIMIT 1
            """,
            (stream_name,),
        )
    else:
        cur.execute(
            """
            SELECT entry_id FROM hw6_entry_journal
            WHERE stream_name = %s
              AND (entry_ms < %s OR (entry_ms = %s AND entry_seq < %s))
            ORDER BY entry_ms DESC, entry_seq DESC
            LIMIT 1
            """,
            (stream_name, min_pending[0], min_pending[0], min_pending[1]),
        )
    row = cur.fetchone()
    return str(row[0]) if row else "0-0"


def _update_watermarks(conn, r: Any) -> None:
    cur = conn.cursor()
    ev_wm = _recompute_watermark(cur, r, EVENTS_STREAM)
    rq_wm = _recompute_watermark(cur, r, REQUESTS_STREAM)
    cur.execute(
        "UPDATE hw6_state SET last_event_id = %s, last_request_id = %s WHERE id = 1",
        (ev_wm, rq_wm),
    )
    conn.commit()


def _bulk_insert(cur, prefix_sql: str, rows: list[tuple[Any, ...]], suffix_sql: str = "", chunk_size: int = 400) -> None:
    if not rows:
        return
    ncols = len(rows[0])
    row_ph = "(" + ",".join(["%s"] * ncols) + ")"
    for i in range(0, len(rows), chunk_size):
        chunk = rows[i : i + chunk_size]
        vals_sql = ",".join([row_ph] * len(chunk))
        params: list[Any] = []
        for r in chunk:
            params.extend(r)
        sql = f"{prefix_sql} VALUES {vals_sql}"
        if suffix_sql:
            sql = f"{sql} {suffix_sql}"
        cur.execute(sql, tuple(params))


class StreamWorker:
    def __init__(self, pause: PauseController) -> None:
        self.pause = pause
        self.r = get_redis_client()
        self.consumer_name = f"worker-{os.getpid()}-{uuid.uuid4().hex[:8]}"
        self.model_host_url = os.environ.get("MODEL_HOST_CONTROL_URL", "http://model-host:8099")
        self.models_dir = Path(os.environ.get("HW6_MODELS_DIR", "/models"))
        self.slices_order, self.slices_map, self.zone_to_slice = load_slices()
        self.req_cfg = load_request_config()
        self.obs_from = date.fromisoformat(self.req_cfg["observed_from"])
        self._retry_after: dict[str, float] = {}
        self._conn = None
        self._comps_cache: dict[str, dict[str, str]] = {}
        self._comps_ts: float = 0.0
        self._schema_cache: dict[tuple[str, str], list[str]] = {}
        self._ensure_groups()

    def _get_conn(self):
        if self._conn is None:
            self._conn = get_db_conn()
        return self._conn

    def _reset_conn(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:
                pass
            self._conn = None

    def _ensure_groups(self) -> None:
        for stream in (EVENTS_STREAM, REQUESTS_STREAM):
            try:
                self.r.xgroup_create(stream, CONSUMER_GROUP, id="0", mkstream=True)
            except Exception as exc:
                if "BUSYGROUP" not in str(exc):
                    raise

    def _reclaim_all_pending(self, stream: str) -> list[tuple[str, dict[str, str]]]:
        claimed: list[tuple[str, dict[str, str]]] = []
        try:
            summary = self.r.xpending(stream, CONSUMER_GROUP)
            cnt = int(summary["pending"]) if isinstance(summary, dict) else int(summary[0])
            if cnt == 0:
                return []
            entries = self.r.xpending_range(stream, CONSUMER_GROUP, min="-", max="+", count=min(cnt, 500))
            ids = [item["message_id"] for item in entries]
            if ids:
                res = self.r.xclaim(stream, CONSUMER_GROUP, self.consumer_name, min_idle_time=0, message_ids=ids)
                for eid, fields in res:
                    claimed.append((eid, fields))
        except Exception:
            pass
        claimed.sort(key=lambda pair: parse_entry_id(pair[0]))
        return claimed

    def _journal_has(self, conn, stream: str, entry_id: str) -> bool:
        cur = conn.cursor()
        cur.execute(
            "SELECT 1 FROM hw6_entry_journal WHERE stream_name = %s AND entry_id = %s",
            (stream, entry_id),
        )
        return cur.fetchone() is not None

    def _process_events_batch(self, entries: list[tuple[str, dict[str, str]]]) -> None:
        if not entries:
            return
        if self.pause.is_armed_for("event") or len(entries) == 1:
            for eid, fields in entries:
                self._process_event(eid, fields)
            return

        conn = self._get_conn()
        try:
            cur = conn.cursor()
            cur.execute("SELECT pg_advisory_xact_lock(606062)")
            cur.execute("SELECT closed_until FROM hw6_state WHERE id = 1")
            closed_until = str(cur.fetchone()[0])

            all_eids = [eid for eid, _ in entries]
            ph = ",".join(["%s"] * len(all_eids))
            cur.execute(
                f"SELECT entry_id FROM hw6_entry_journal WHERE stream_name = %s AND entry_id IN ({ph})",
                tuple([EVENTS_STREAM] + all_eids),
            )
            already_journaled = {str(row[0]) for row in cur.fetchall()}

            parsed_items: list[tuple[str, int, int, bool, str | None, int | None, date | None, str | None, int | None, str | None]] = []
            cand_event_ids: set[str] = set()
            cand_dates: set[str] = set()

            for entry_id, fields in entries:
                if entry_id in already_journaled:
                    continue
                ms, seq = parse_entry_id(entry_id)
                raw_payload = fields.get(PAYLOAD_FIELD)
                parsed_ev_id: str | None = None
                parsed_obj: Any = None
                if isinstance(raw_payload, str):
                    try:
                        parsed_obj = json.loads(raw_payload)
                        if isinstance(parsed_obj, dict) and isinstance(parsed_obj.get("event_id"), str):
                            parsed_ev_id = parsed_obj["event_id"]
                    except Exception:
                        parsed_obj = None

                valid = False
                event_id = None
                zone_id = None
                ev_date = None
                ev_date_str = None
                trip_count = None
                if (
                    isinstance(parsed_obj, dict)
                    and set(parsed_obj.keys()) == {"event_id", "zone_id", "date", "trip_count"}
                ):
                    e_id = parsed_obj["event_id"]
                    z_id = parsed_obj["zone_id"]
                    d_val = parse_iso_date(parsed_obj["date"])
                    tc = parsed_obj["trip_count"]
                    if (
                        isinstance(e_id, str)
                        and len(e_id) > 0
                        and isinstance(z_id, int)
                        and not isinstance(z_id, bool)
                        and z_id in self.zone_to_slice
                        and d_val is not None
                        and isinstance(tc, int)
                        and not isinstance(tc, bool)
                        and tc >= 0
                    ):
                        valid = True
                        event_id = e_id
                        zone_id = z_id
                        ev_date = d_val
                        ev_date_str = d_val.isoformat()
                        trip_count = tc
                        cand_event_ids.add(e_id)
                        cand_dates.add(ev_date_str)

                parsed_items.append(
                    (entry_id, ms, seq, valid, event_id, zone_id, ev_date, ev_date_str, trip_count, parsed_ev_id)
                )

            reg_map: dict[str, tuple[int, str, int]] = {}
            if cand_event_ids:
                ev_list = list(cand_event_ids)
                for i in range(0, len(ev_list), 500):
                    chunk = ev_list[i : i + 500]
                    cph = ",".join(["%s"] * len(chunk))
                    cur.execute(
                        f"SELECT event_id, zone_id, event_date, trip_count FROM hw6_events_registry WHERE event_id IN ({cph})",
                        tuple(chunk),
                    )
                    for r_eid, r_z, r_d, r_tc in cur.fetchall():
                        reg_map[str(r_eid)] = (int(r_z), str(r_d), int(r_tc))

            pair_map: dict[tuple[int, str], int] = {}
            if cand_dates:
                dt_list = list(cand_dates)
                for i in range(0, len(dt_list), 200):
                    chunk = dt_list[i : i + 200]
                    cph = ",".join(["%s"] * len(chunk))
                    cur.execute(
                        f"SELECT zone_id, event_date, trip_count FROM hw6_daily_zone WHERE event_date IN ({cph})",
                        tuple(chunk),
                    )
                    for r_z, r_d, r_tc in cur.fetchall():
                        pair_map[(int(r_z), str(r_d))] = int(r_tc)

            now_iso = utc_now_iso()
            d_received = 0
            d_invalid = 0
            d_conflicts = 0
            d_closed_past = 0
            d_duplicates = 0
            d_attributed = 0
            new_reg_rows: list[tuple[Any, ...]] = []
            new_daily_rows: list[tuple[Any, ...]] = []
            new_rej_rows: list[tuple[Any, ...]] = []
            new_journal_rows: list[tuple[Any, ...]] = []

            for (
                entry_id,
                ms,
                seq,
                valid,
                event_id,
                zone_id,
                ev_date,
                ev_date_str,
                trip_count,
                parsed_ev_id,
            ) in parsed_items:
                d_received += 1
                if not valid:
                    outcome = "invalid_event"
                    d_invalid += 1
                    new_rej_rows.append(
                        (entry_id, ms, seq, "event", "invalid_event", parsed_ev_id, None, None, now_iso)
                    )
                else:
                    assert event_id is not None and zone_id is not None and ev_date is not None and ev_date_str is not None and trip_count is not None
                    reg = reg_map.get(event_id)
                    if reg is not None:
                        if reg[0] == zone_id and reg[1] == ev_date_str and reg[2] == trip_count:
                            outcome = "duplicate"
                            d_duplicates += 1
                        else:
                            outcome = "conflict"
                            d_conflicts += 1
                            new_rej_rows.append(
                                (entry_id, ms, seq, "event", "conflict", event_id, None, "event_id", now_iso)
                            )
                    elif ev_date_str < closed_until:
                        outcome = "closed_past"
                        d_closed_past += 1
                        new_rej_rows.append(
                            (entry_id, ms, seq, "event", "closed_past", event_id, None, None, now_iso)
                        )
                    else:
                        pkey = (zone_id, ev_date_str)
                        prev_tc = pair_map.get(pkey)
                        if prev_tc is not None and prev_tc != trip_count:
                            outcome = "conflict"
                            d_conflicts += 1
                            new_rej_rows.append(
                                (entry_id, ms, seq, "event", "conflict", event_id, None, "daily_pair", now_iso)
                            )
                        else:
                            outcome = "accepted"
                            d_attributed += 1
                            reg_map[event_id] = (zone_id, ev_date_str, trip_count)
                            new_reg_rows.append((event_id, zone_id, ev_date_str, trip_count))
                            if prev_tc is None:
                                pair_map[pkey] = trip_count
                                sl = self.zone_to_slice[zone_id]
                                wk = week_monday(ev_date).isoformat()
                                new_daily_rows.append((zone_id, ev_date_str, sl, wk, trip_count, event_id))
                new_journal_rows.append((EVENTS_STREAM, entry_id, ms, seq, outcome))

            _bulk_insert(
                cur,
                "INSERT INTO hw6_events_registry (event_id, zone_id, event_date, trip_count)",
                new_reg_rows,
                "ON CONFLICT DO NOTHING",
            )
            _bulk_insert(
                cur,
                "INSERT INTO hw6_daily_zone (zone_id, event_date, slice_name, week_start, trip_count, first_event_id)",
                new_daily_rows,
                "ON CONFLICT DO NOTHING",
            )
            _bulk_insert(
                cur,
                "INSERT INTO hw6_rejections (entry_id, entry_ms, entry_seq, kind, reason, event_id, request_id, detail, at)",
                new_rej_rows,
            )
            _bulk_insert(
                cur,
                "INSERT INTO hw6_entry_journal (stream_name, entry_id, entry_ms, entry_seq, outcome)",
                new_journal_rows,
                "ON CONFLICT DO NOTHING",
            )
            if d_received > 0:
                cur.execute(
                    """
                    UPDATE hw6_state
                    SET received_total = received_total + %s,
                        invalid_events = invalid_events + %s,
                        conflicts = conflicts + %s,
                        closed_past_rejected = closed_past_rejected + %s,
                        duplicates = duplicates + %s,
                        attributed_new = attributed_new + %s,
                        since_received = since_received + %s,
                        since_invalid = since_invalid + %s
                    WHERE id = 1
                    """,
                    (
                        d_received,
                        d_invalid,
                        d_conflicts,
                        d_closed_past,
                        d_duplicates,
                        d_attributed,
                        d_received,
                        d_invalid,
                    ),
                )
            conn.commit()
            self.r.xack(EVENTS_STREAM, CONSUMER_GROUP, *all_eids)
            _update_watermarks(conn, self.r)
        except Exception:
            self._reset_conn()
            raise

    def _process_event(self, entry_id: str, fields: dict[str, str]) -> None:
        conn = self._get_conn()
        try:
            if self._journal_has(conn, EVENTS_STREAM, entry_id):
                self.r.xack(EVENTS_STREAM, CONSUMER_GROUP, entry_id)
                _update_watermarks(conn, self.r)
                return

            raw_payload = fields.get(PAYLOAD_FIELD)
            parsed_ev_id: str | None = None
            parsed_obj: Any = None
            if isinstance(raw_payload, str):
                try:
                    parsed_obj = json.loads(raw_payload)
                    if isinstance(parsed_obj, dict) and isinstance(parsed_obj.get("event_id"), str):
                        parsed_ev_id = parsed_obj["event_id"]
                except Exception:
                    parsed_obj = None

            self.pause.maybe_pause(
                "after_receive",
                "event",
                {"id": entry_id, "event_id": parsed_ev_id, "request_id": None},
            )

            ms, seq = parse_entry_id(entry_id)
            now_iso = utc_now_iso()
            cur = conn.cursor()
            cur.execute("SELECT pg_advisory_xact_lock(606062)")
            cur.execute(
                "SELECT 1 FROM hw6_entry_journal WHERE stream_name = %s AND entry_id = %s",
                (EVENTS_STREAM, entry_id),
            )
            if cur.fetchone() is not None:
                conn.commit()
                self.r.xack(EVENTS_STREAM, CONSUMER_GROUP, entry_id)
                _update_watermarks(conn, self.r)
                return

            cur.execute("SELECT closed_until FROM hw6_state WHERE id = 1")
            closed_until = str(cur.fetchone()[0])

            valid = False
            event_id = None
            zone_id = None
            ev_date_str = None
            ev_date = None
            trip_count = None
            if (
                isinstance(parsed_obj, dict)
                and set(parsed_obj.keys()) == {"event_id", "zone_id", "date", "trip_count"}
            ):
                e_id = parsed_obj["event_id"]
                z_id = parsed_obj["zone_id"]
                d_val = parse_iso_date(parsed_obj["date"])
                tc = parsed_obj["trip_count"]
                if (
                    isinstance(e_id, str)
                    and len(e_id) > 0
                    and isinstance(z_id, int)
                    and not isinstance(z_id, bool)
                    and z_id in self.zone_to_slice
                    and d_val is not None
                    and isinstance(tc, int)
                    and not isinstance(tc, bool)
                    and tc >= 0
                ):
                    valid = True
                    event_id = e_id
                    zone_id = z_id
                    ev_date = d_val
                    ev_date_str = d_val.isoformat()
                    trip_count = tc

            outcome = ""
            if not valid:
                outcome = "invalid_event"
                cur.execute(
                    """
                    UPDATE hw6_state
                    SET received_total = received_total + 1,
                        invalid_events = invalid_events + 1,
                        since_received = since_received + 1,
                        since_invalid = since_invalid + 1
                    WHERE id = 1
                    """
                )
                cur.execute(
                    """
                    INSERT INTO hw6_rejections
                    (entry_id, entry_ms, entry_seq, kind, reason, event_id, request_id, detail, at)
                    VALUES (%s, %s, %s, 'event', 'invalid_event', %s, NULL, NULL, %s)
                    """,
                    (entry_id, ms, seq, parsed_ev_id, now_iso),
                )
            else:
                cur.execute(
                    "SELECT zone_id, event_date, trip_count FROM hw6_events_registry WHERE event_id = %s",
                    (event_id,),
                )
                reg = cur.fetchone()
                if reg is not None:
                    if int(reg[0]) == zone_id and str(reg[1]) == ev_date_str and int(reg[2]) == trip_count:
                        outcome = "duplicate"
                        cur.execute(
                            """
                            UPDATE hw6_state
                            SET received_total = received_total + 1,
                                duplicates = duplicates + 1,
                                since_received = since_received + 1
                            WHERE id = 1
                            """
                        )
                    else:
                        outcome = "conflict"
                        cur.execute(
                            """
                            UPDATE hw6_state
                            SET received_total = received_total + 1,
                                conflicts = conflicts + 1,
                                since_received = since_received + 1
                            WHERE id = 1
                            """
                        )
                        cur.execute(
                            """
                            INSERT INTO hw6_rejections
                            (entry_id, entry_ms, entry_seq, kind, reason, event_id, request_id, detail, at)
                            VALUES (%s, %s, %s, 'event', 'conflict', %s, NULL, 'event_id', %s)
                            """,
                            (entry_id, ms, seq, event_id, now_iso),
                        )
                elif ev_date_str < closed_until:
                    outcome = "closed_past"
                    cur.execute(
                        """
                        UPDATE hw6_state
                        SET received_total = received_total + 1,
                            closed_past_rejected = closed_past_rejected + 1,
                            since_received = since_received + 1
                        WHERE id = 1
                        """
                    )
                    cur.execute(
                        """
                        INSERT INTO hw6_rejections
                        (entry_id, entry_ms, entry_seq, kind, reason, event_id, request_id, detail, at)
                        VALUES (%s, %s, %s, 'event', 'closed_past', %s, NULL, NULL, %s)
                        """,
                        (entry_id, ms, seq, event_id, now_iso),
                    )
                else:
                    cur.execute(
                        "SELECT trip_count FROM hw6_daily_zone WHERE zone_id = %s AND event_date = %s",
                        (zone_id, ev_date_str),
                    )
                    pair_row = cur.fetchone()
                    if pair_row is not None and int(pair_row[0]) != trip_count:
                        outcome = "conflict"
                        cur.execute(
                            """
                            UPDATE hw6_state
                            SET received_total = received_total + 1,
                                conflicts = conflicts + 1,
                                since_received = since_received + 1
                            WHERE id = 1
                            """
                        )
                        cur.execute(
                            """
                            INSERT INTO hw6_rejections
                            (entry_id, entry_ms, entry_seq, kind, reason, event_id, request_id, detail, at)
                            VALUES (%s, %s, %s, 'event', 'conflict', %s, NULL, 'daily_pair', %s)
                            """,
                            (entry_id, ms, seq, event_id, now_iso),
                        )
                    else:
                        outcome = "accepted"
                        cur.execute(
                            """
                            INSERT INTO hw6_events_registry (event_id, zone_id, event_date, trip_count)
                            VALUES (%s, %s, %s, %s)
                            """,
                            (event_id, zone_id, ev_date_str, trip_count),
                        )
                        if pair_row is None:
                            sl = self.zone_to_slice[zone_id]
                            wk = week_monday(ev_date).isoformat()
                            cur.execute(
                                """
                                INSERT INTO hw6_daily_zone
                                (zone_id, event_date, slice_name, week_start, trip_count, first_event_id)
                                VALUES (%s, %s, %s, %s, %s, %s)
                                """,
                                (zone_id, ev_date_str, sl, wk, trip_count, event_id),
                            )
                        cur.execute(
                            """
                            UPDATE hw6_state
                            SET received_total = received_total + 1,
                                attributed_new = attributed_new + 1,
                                since_received = since_received + 1
                            WHERE id = 1
                            """
                        )

            cur.execute(
                """
                INSERT INTO hw6_entry_journal (stream_name, entry_id, entry_ms, entry_seq, outcome)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT DO NOTHING
                """,
                (EVENTS_STREAM, entry_id, ms, seq, outcome),
            )
            conn.commit()

            if outcome == "accepted":
                self.pause.maybe_pause(
                    "after_state_write",
                    "event",
                    {"id": entry_id, "event_id": event_id, "request_id": None},
                )

            self.r.xack(EVENTS_STREAM, CONSUMER_GROUP, entry_id)
            _update_watermarks(conn, self.r)
        except Exception:
            self._reset_conn()
            raise

    def _compute_slice_features(self, cur, slice_name: str, as_of_d: date) -> list[float]:
        cur.execute(
            """
            SELECT week_start, COALESCE(SUM(trip_count), 0)
            FROM hw6_daily_zone
            WHERE slice_name = %s AND event_date < %s
            GROUP BY week_start
            """,
            (slice_name, as_of_d.isoformat()),
        )
        weekly: dict[date, int] = {}
        for wk_s, tot in cur.fetchall():
            weekly[date.fromisoformat(wk_s)] = int(tot)
        return compute_course_features(weekly, as_of_d, self.obs_from)

    def _get_components(self, force: bool = False) -> dict[str, dict[str, str]]:
        now = time.monotonic()
        if not force and self._comps_cache and (now - self._comps_ts) < 0.5:
            return self._comps_cache
        try:
            code, data = http_json("GET", f"{self.model_host_url}/components", timeout=3.0)
            if code == 200 and isinstance(data, dict):
                self._comps_cache = data.get("components", {})
                self._comps_ts = now
                return self._comps_cache
        except Exception:
            pass
        return self._comps_cache

    def _build_vector_for_model(self, mname: str, mver: str, course_feats: list[float], as_of_d: date) -> list[float] | None:
        key = (mname, mver)
        order = self._schema_cache.get(key)
        if order is None:
            schema_p = self.models_dir / mname / mver / "schema.json"
            if not schema_p.is_file():
                return course_feats
            try:
                order = list(json.loads(schema_p.read_text(encoding="utf-8"))["feature_order"])
                self._schema_cache[key] = order
            except Exception:
                return None
        if order == COURSE_FEATURE_ORDER:
            return course_feats
        fmap = dict(zip(COURSE_FEATURE_ORDER, course_feats))
        ang = 2.0 * math.pi * (as_of_d.month - 1) / 12.0
        fmap["month_sin"] = math.sin(ang)
        fmap["month_cos"] = math.cos(ang)
        out: list[float] = []
        for k in order:
            if k not in fmap:
                return None
            out.append(float(fmap[k]))
        return out

    def _record_call_failure(self, conn, rid: str, mname: str, mver: str, choice_epoch: int | None) -> None:
        policy = load_policy()
        rb_limit = int(policy["rollback_failures"])
        cur = conn.cursor()
        cur.execute("SELECT pg_advisory_xact_lock(606063)")
        cur.execute("SELECT failed_recorded FROM hw6_request_choices WHERE request_id = %s", (rid,))
        row = cur.fetchone()
        if not row or row[0]:
            conn.commit()
            return
        cur.execute("UPDATE hw6_request_choices SET failed_recorded = TRUE WHERE request_id = %s", (rid,))

        cur.execute(
            """
            SELECT active_model_name, active_model_version, previous_model_name, previous_version,
                   failure_streak, streak_epoch, active_epoch, auto_rollback_armed
            FROM hw6_state WHERE id = 1
            """
        )
        st = cur.fetchone()
        act_m, act_v, prev_m, prev_v, streak, s_epoch, a_epoch, armed = st
        if act_m == mname and act_v == mver and choice_epoch == a_epoch:
            if s_epoch != a_epoch:
                new_streak = 1
            else:
                new_streak = int(streak) + 1
            new_s_epoch = a_epoch
            if armed and prev_m and prev_v and new_streak >= rb_limit:
                rb_id = f"auto-{uuid.uuid4().hex[:10]}"
                new_state_id = f"s-{uuid.uuid4().hex[:8]}"
                rb_obj = {
                    "rollback_id": rb_id,
                    "kind": "automatic",
                    "reason": f"failure_streak={new_streak}>={rb_limit}",
                    "from": {"model_name": act_m, "model_version": act_v},
                    "to": {"model_name": prev_m, "model_version": prev_v},
                    "at": utc_now_iso(),
                }
                cur.execute(
                    """
                    UPDATE hw6_state
                    SET active_model_name = %s,
                        active_model_version = %s,
                        previous_model_name = %s,
                        previous_version = %s,
                        state_id = %s,
                        failure_streak = %s,
                        streak_epoch = %s,
                        active_epoch = %s,
                        auto_rollback_armed = FALSE,
                        last_rollback_json = %s
                    WHERE id = 1
                    """,
                    (
                        prev_m,
                        prev_v,
                        act_m,
                        act_v,
                        new_state_id,
                        new_streak,
                        new_s_epoch,
                        a_epoch + 1,
                        json.dumps(rb_obj),
                    ),
                )
            else:
                cur.execute(
                    "UPDATE hw6_state SET failure_streak = %s, streak_epoch = %s WHERE id = 1",
                    (new_streak, new_s_epoch),
                )
        conn.commit()

    def _process_request(self, entry_id: str, fields: dict[str, str]) -> None:
        now_mono = time.monotonic()
        if now_mono < self._retry_after.get(entry_id, 0.0):
            return

        conn = self._get_conn()
        try:
            if self._journal_has(conn, REQUESTS_STREAM, entry_id):
                self.r.xack(REQUESTS_STREAM, CONSUMER_GROUP, entry_id)
                self._retry_after.pop(entry_id, None)
                _update_watermarks(conn, self.r)
                return

            cur = conn.cursor()
            cur.execute(
                """
                SELECT request_id, batch_id, slice, as_of, educational_now,
                       features_json, model_name, model_version, choice_epoch, completed
                FROM hw6_request_choices
                WHERE entry_id = %s
                """,
                (entry_id,),
            )
            existing_choice = cur.fetchone()

            if existing_choice is None:
                raw_payload = fields.get(PAYLOAD_FIELD)
                batch_id = fields.get("batch_id")
                parsed_req_id: str | None = None
                parsed_obj: Any = None
                if isinstance(raw_payload, str):
                    try:
                        parsed_obj = json.loads(raw_payload)
                        if isinstance(parsed_obj, dict) and isinstance(parsed_obj.get("request_id"), str):
                            parsed_req_id = parsed_obj["request_id"]
                    except Exception:
                        parsed_obj = None

                self.pause.maybe_pause(
                    "after_receive",
                    "forecast",
                    {"id": entry_id, "event_id": None, "request_id": parsed_req_id},
                )

                ms, seq = parse_entry_id(entry_id)
                now_iso = utc_now_iso()
                cur.execute("SELECT pg_advisory_xact_lock(606063)")
                cur.execute("SELECT now_date, active_model_name, active_model_version, active_epoch FROM hw6_state WHERE id = 1")
                cur_now_str, act_m, act_v, act_epoch = cur.fetchone()

                valid_schema = False
                req_id = None
                sl = None
                as_of_d = None
                as_of_str = None
                if (
                    isinstance(parsed_obj, dict)
                    and set(parsed_obj.keys()) == {"request_id", "slice", "as_of"}
                ):
                    r_id = parsed_obj["request_id"]
                    s_val = parsed_obj["slice"]
                    d_val = parse_iso_date(parsed_obj["as_of"])
                    if (
                        isinstance(r_id, str)
                        and len(r_id) > 0
                        and isinstance(s_val, str)
                        and s_val in self.slices_map
                        and d_val is not None
                        and is_monday(d_val)
                    ):
                        valid_schema = True
                        req_id = r_id
                        sl = s_val
                        as_of_d = d_val
                        as_of_str = d_val.isoformat()

                if not valid_schema:
                    cur.execute(
                        "UPDATE hw6_state SET requests_invalid = requests_invalid + 1 WHERE id = 1"
                    )
                    cur.execute(
                        """
                        INSERT INTO hw6_rejections
                        (entry_id, entry_ms, entry_seq, kind, reason, event_id, request_id, detail, at)
                        VALUES (%s, %s, %s, 'request', 'invalid_request', NULL, %s, NULL, %s)
                        """,
                        (entry_id, ms, seq, parsed_req_id, now_iso),
                    )
                    cur.execute(
                        """
                        INSERT INTO hw6_entry_journal (stream_name, entry_id, entry_ms, entry_seq, outcome)
                        VALUES (%s, %s, %s, %s, 'invalid_request')
                        ON CONFLICT DO NOTHING
                        """,
                        (REQUESTS_STREAM, entry_id, ms, seq),
                    )
                    conn.commit()
                    self.r.xack(REQUESTS_STREAM, CONSUMER_GROUP, entry_id)
                    _update_watermarks(conn, self.r)
                    return

                cur.execute("SELECT slice, as_of FROM hw6_request_choices WHERE request_id = %s", (req_id,))
                prev = cur.fetchone()
                if prev is not None:
                    if str(prev[0]) == sl and str(prev[1]) == as_of_str:
                        cur.execute(
                            """
                            INSERT INTO hw6_entry_journal (stream_name, entry_id, entry_ms, entry_seq, outcome)
                            VALUES (%s, %s, %s, %s, 'replay')
                            ON CONFLICT DO NOTHING
                            """,
                            (REQUESTS_STREAM, entry_id, ms, seq),
                        )
                        conn.commit()
                        self.r.xack(REQUESTS_STREAM, CONSUMER_GROUP, entry_id)
                        _update_watermarks(conn, self.r)
                        return
                    else:
                        cur.execute(
                            "UPDATE hw6_state SET requests_conflict = requests_conflict + 1 WHERE id = 1"
                        )
                        cur.execute(
                            """
                            INSERT INTO hw6_rejections
                            (entry_id, entry_ms, entry_seq, kind, reason, event_id, request_id, detail, at)
                            VALUES (%s, %s, %s, 'request', 'conflict', NULL, %s, 'request_id', %s)
                            """,
                            (entry_id, ms, seq, req_id, now_iso),
                        )
                        cur.execute(
                            """
                            INSERT INTO hw6_entry_journal (stream_name, entry_id, entry_ms, entry_seq, outcome)
                            VALUES (%s, %s, %s, %s, 'conflict')
                            ON CONFLICT DO NOTHING
                            """,
                            (REQUESTS_STREAM, entry_id, ms, seq),
                        )
                        conn.commit()
                        self.r.xack(REQUESTS_STREAM, CONSUMER_GROUP, entry_id)
                        _update_watermarks(conn, self.r)
                        return

                if as_of_str != str(cur_now_str):
                    cur.execute(
                        "UPDATE hw6_state SET requests_invalid = requests_invalid + 1 WHERE id = 1"
                    )
                    cur.execute(
                        """
                        INSERT INTO hw6_rejections
                        (entry_id, entry_ms, entry_seq, kind, reason, event_id, request_id, detail, at)
                        VALUES (%s, %s, %s, 'request', 'invalid_request', NULL, %s, NULL, %s)
                        """,
                        (entry_id, ms, seq, req_id, now_iso),
                    )
                    cur.execute(
                        """
                        INSERT INTO hw6_entry_journal (stream_name, entry_id, entry_ms, entry_seq, outcome)
                        VALUES (%s, %s, %s, %s, 'invalid_request')
                        ON CONFLICT DO NOTHING
                        """,
                        (REQUESTS_STREAM, entry_id, ms, seq),
                    )
                    conn.commit()
                    self.r.xack(REQUESTS_STREAM, CONSUMER_GROUP, entry_id)
                    _update_watermarks(conn, self.r)
                    return

                feats = self._compute_slice_features(cur, sl, as_of_d)
                chosen_m: str | None = None
                chosen_v: str | None = None
                chosen_epoch: int | None = None

                if batch_id:
                    cur.execute("SELECT model_name, model_version FROM hw6_batches WHERE batch_id = %s", (batch_id,))
                    brow = cur.fetchone()
                    if brow is not None:
                        chosen_m, chosen_v = str(brow[0]), str(brow[1])
                        chosen_epoch = act_epoch if (chosen_m == act_m and chosen_v == act_v) else 0
                    elif act_m and act_v:
                        chosen_m, chosen_v = str(act_m), str(act_v)
                        chosen_epoch = int(act_epoch)
                        cur.execute(
                            """
                            INSERT INTO hw6_batches (batch_id, model_name, model_version, created_at)
                            VALUES (%s, %s, %s, %s)
                            ON CONFLICT DO NOTHING
                            """,
                            (batch_id, chosen_m, chosen_v, now_iso),
                        )
                elif act_m and act_v:
                    chosen_m, chosen_v = str(act_m), str(act_v)
                    chosen_epoch = int(act_epoch)

                cur.execute(
                    """
                    INSERT INTO hw6_request_choices
                    (request_id, entry_id, batch_id, slice, as_of, educational_now,
                     features_json, model_name, model_version, choice_epoch, failed_recorded, completed, created_at)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, FALSE, FALSE, %s)
                    """,
                    (
                        req_id,
                        entry_id,
                        batch_id,
                        sl,
                        as_of_str,
                        str(cur_now_str),
                        json.dumps(feats),
                        chosen_m,
                        chosen_v,
                        chosen_epoch,
                        now_iso,
                    ),
                )
                conn.commit()

                existing_choice = (
                    req_id,
                    batch_id,
                    sl,
                    as_of_str,
                    str(cur_now_str),
                    json.dumps(feats),
                    chosen_m,
                    chosen_v,
                    chosen_epoch,
                    False,
                )

                if chosen_m and chosen_v:
                    self.pause.maybe_pause(
                        "after_choice_write",
                        "forecast",
                        {
                            "id": entry_id,
                            "event_id": None,
                            "request_id": req_id,
                            "model_name": chosen_m,
                            "model_version": chosen_v,
                            "slice": sl,
                        },
                    )

            (
                req_id,
                batch_id,
                sl,
                as_of_str,
                edu_now,
                feats_json,
                chosen_m,
                chosen_v,
                chosen_epoch,
                completed,
            ) = existing_choice

            if completed:
                ms, seq = parse_entry_id(entry_id)
                cur = conn.cursor()
                cur.execute(
                    """
                    INSERT INTO hw6_entry_journal (stream_name, entry_id, entry_ms, entry_seq, outcome)
                    VALUES (%s, %s, %s, %s, 'completed')
                    ON CONFLICT DO NOTHING
                    """,
                    (REQUESTS_STREAM, entry_id, ms, seq),
                )
                conn.commit()
                self.r.xack(REQUESTS_STREAM, CONSUMER_GROUP, entry_id)
                self._retry_after.pop(entry_id, None)
                _update_watermarks(conn, self.r)
                return

            if not chosen_m or not chosen_v:
                cur = conn.cursor()
                cur.execute("SELECT pg_advisory_xact_lock(606063)")
                cur.execute("SELECT active_model_name, active_model_version, active_epoch FROM hw6_state WHERE id = 1")
                act_m, act_v, act_epoch = cur.fetchone()
                if batch_id:
                    cur.execute("SELECT model_name, model_version FROM hw6_batches WHERE batch_id = %s", (batch_id,))
                    brow = cur.fetchone()
                    if brow:
                        chosen_m, chosen_v = str(brow[0]), str(brow[1])
                        chosen_epoch = int(act_epoch) if (chosen_m == act_m and chosen_v == act_v) else 0
                    elif act_m and act_v:
                        chosen_m, chosen_v = str(act_m), str(act_v)
                        chosen_epoch = int(act_epoch)
                        cur.execute(
                            """
                            INSERT INTO hw6_batches (batch_id, model_name, model_version, created_at)
                            VALUES (%s, %s, %s, %s)
                            ON CONFLICT DO NOTHING
                            """,
                            (batch_id, chosen_m, chosen_v, utc_now_iso()),
                        )
                elif act_m and act_v:
                    chosen_m, chosen_v = str(act_m), str(act_v)
                    chosen_epoch = int(act_epoch)

                if chosen_m and chosen_v:
                    cur.execute(
                        """
                        UPDATE hw6_request_choices
                        SET model_name = %s, model_version = %s, choice_epoch = %s
                        WHERE request_id = %s
                        """,
                        (chosen_m, chosen_v, chosen_epoch, req_id),
                    )
                    conn.commit()
                    self.pause.maybe_pause(
                        "after_choice_write",
                        "forecast",
                        {
                            "id": entry_id,
                            "event_id": None,
                            "request_id": req_id,
                            "model_name": chosen_m,
                            "model_version": chosen_v,
                            "slice": sl,
                        },
                    )
                else:
                    conn.commit()
                    self._retry_after[entry_id] = time.monotonic() + 0.3
                    return

            comps = self._get_components()
            addr = comps.get(chosen_m, {}).get(chosen_v)
            if not addr:
                comps = self._get_components(force=True)
                addr = comps.get(chosen_m, {}).get(chosen_v)
            if not addr:
                self._record_call_failure(conn, req_id, chosen_m, chosen_v, chosen_epoch)
                self._retry_after[entry_id] = time.monotonic() + 0.4
                return

            as_of_d = date.fromisoformat(as_of_str)
            course_feats = json.loads(feats_json)
            vec = self._build_vector_for_model(chosen_m, chosen_v, course_feats, as_of_d)
            if vec is None:
                self._record_call_failure(conn, req_id, chosen_m, chosen_v, chosen_epoch)
                self._retry_after[entry_id] = time.monotonic() + 0.5
                return

            try:
                status_code, resp_data = http_json(
                    "POST",
                    f"http://{addr}/predict",
                    body={"features": vec},
                    headers={"X-HW6-Request-Id": req_id},
                    timeout=2.5,
                )
            except Exception:
                self._comps_ts = 0.0
                self._record_call_failure(conn, req_id, chosen_m, chosen_v, chosen_epoch)
                self._retry_after[entry_id] = time.monotonic() + 0.4
                return

            if (
                status_code != 200
                or not isinstance(resp_data, dict)
                or isinstance(resp_data.get("value"), bool)
                or not isinstance(resp_data.get("value"), (int, float))
                or not math.isfinite(float(resp_data["value"]))
                or float(resp_data["value"]) < 0.0
            ):
                self._record_call_failure(conn, req_id, chosen_m, chosen_v, chosen_epoch)
                self._retry_after[entry_id] = time.monotonic() + 0.4
                return

            val = float(resp_data["value"])
            w_end = (as_of_d + timedelta(days=7)).isoformat()
            ms, seq = parse_entry_id(entry_id)

            cur = conn.cursor()
            cur.execute("SELECT pg_advisory_xact_lock(606063)")
            cur.execute("SELECT 1 FROM hw6_forecasts WHERE request_id = %s", (req_id,))
            if cur.fetchone() is None:
                cur.execute(
                    """
                    INSERT INTO hw6_forecasts
                    (request_id, slice, target_week_start, target_week_end, status, value,
                     model_name, model_version, educational_now, created_at)
                    VALUES (%s, %s, %s, %s, 'ok', %s, %s, %s, %s, %s)
                    """,
                    (req_id, sl, as_of_str, w_end, val, chosen_m, chosen_v, edu_now, utc_now_iso()),
                )
                cur.execute("UPDATE hw6_state SET forecasts_written = forecasts_written + 1 WHERE id = 1")
            cur.execute("UPDATE hw6_request_choices SET completed = TRUE WHERE request_id = %s", (req_id,))
            cur.execute(
                """
                INSERT INTO hw6_entry_journal (stream_name, entry_id, entry_ms, entry_seq, outcome)
                VALUES (%s, %s, %s, %s, 'completed')
                ON CONFLICT DO NOTHING
                """,
                (REQUESTS_STREAM, entry_id, ms, seq),
            )
            cur.execute("SELECT active_model_name, active_model_version, active_epoch FROM hw6_state WHERE id = 1")
            act_m, act_v, act_epoch = cur.fetchone()
            if chosen_m == act_m and chosen_v == act_v and chosen_epoch == act_epoch:
                cur.execute(
                    "UPDATE hw6_state SET failure_streak = 0, streak_epoch = %s WHERE id = 1",
                    (act_epoch,),
                )
            conn.commit()

            self.pause.maybe_pause(
                "after_result_write_before_ack",
                "forecast",
                {"id": entry_id, "event_id": None, "request_id": req_id},
            )

            self.r.xack(REQUESTS_STREAM, CONSUMER_GROUP, entry_id)
            self._retry_after.pop(entry_id, None)
            _update_watermarks(conn, self.r)
        except Exception:
            self._reset_conn()
            raise

    def run_forever(self) -> None:
        ev_pending = self._reclaim_all_pending(EVENTS_STREAM)
        if ev_pending:
            self._process_events_batch(ev_pending)
        pending_requests = self._reclaim_all_pending(REQUESTS_STREAM)
        for eid, fields in pending_requests:
            self._process_request(eid, fields)

        while True:
            did_work = False

            ev_res = self.r.xreadgroup(
                CONSUMER_GROUP, self.consumer_name, {EVENTS_STREAM: ">"}, count=1000, block=10
            )
            if ev_res:
                for _sname, entries in ev_res:
                    self._process_events_batch(entries)
                    did_work = True
                continue

            try:
                summary = self.r.xpending(REQUESTS_STREAM, CONSUMER_GROUP)
                cnt = int(summary["pending"]) if isinstance(summary, dict) else int(summary[0])
                if cnt > 0:
                    p_entries = self.r.xpending_range(REQUESTS_STREAM, CONSUMER_GROUP, min="-", max="+", count=min(cnt, 200))
                    now_mono = time.monotonic()
                    due_ids = [
                        item["message_id"]
                        for item in p_entries
                        if now_mono >= self._retry_after.get(item["message_id"], 0.0)
                    ]
                    if due_ids:
                        claimed = self.r.xclaim(
                            REQUESTS_STREAM, CONSUMER_GROUP, self.consumer_name, min_idle_time=0, message_ids=due_ids
                        )
                        claimed.sort(key=lambda pair: parse_entry_id(pair[0]))
                        for eid, fields in claimed:
                            self._process_request(eid, fields)
                            did_work = True
            except Exception:
                pass

            rq_res = self.r.xreadgroup(
                CONSUMER_GROUP, self.consumer_name, {REQUESTS_STREAM: ">"}, count=100, block=50
            )
            if rq_res:
                for _sname, entries in rq_res:
                    for eid, fields in entries:
                        self._process_request(eid, fields)
                        did_work = True

            if not did_work:
                time.sleep(0.05)


def main() -> None:
    ensure_schema()
    pause = PauseController()
    worker = StreamWorker(pause)
    port = int(os.environ.get("WORKER_CONTROL_PORT", "8083"))

    class WorkerControlHandler(JsonHandlerBase):
        def do_GET(self):
            path = urllib.parse.urlparse(self.path).path
            if path == "/health":
                self.send_json(200, {"status": "ok"})
                return
            if path == "/admin/pause":
                self.send_json(200, pause.status())
                return
            self.send_error_json(404, "not_found", "unknown endpoint")

        def do_POST(self):
            path = urllib.parse.urlparse(self.path).path
            if path == "/admin/pause":
                body, err = self.read_json_body()
                if err or not isinstance(body, dict):
                    self.send_error_json(400, "invalid_request", "json object required")
                    return
                if not set(body.keys()).issubset({"point", "kind"}) or "point" not in body:
                    self.send_error_json(400, "invalid_request", "only point and optional kind allowed")
                    return
                ok, res = pause.arm(str(body["point"]), body.get("kind"))
                if not ok:
                    self.send_error_json(400, "invalid_request", str(res))
                    return
                self.send_json(200, res)
                return
            if path == "/admin/resume":
                self.send_json(200, pause.resume())
                return
            self.send_error_json(404, "not_found", "unknown endpoint")

    server = run_http_server("0.0.0.0", port, WorkerControlHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    worker.run_forever()


if __name__ == "__main__":
    main()
