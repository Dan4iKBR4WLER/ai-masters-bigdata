from __future__ import annotations

import hashlib
import json
import math
import os
import shutil
import subprocess
import tempfile
import urllib.parse
import uuid
from datetime import date, timedelta
from pathlib import Path
from typing import Any

from hw6_app.common import (
    ALL_REJECTION_REASONS,
    CONSUMER_GROUP,
    COURSE_FEATURE_ORDER,
    EVENTS_STREAM,
    PAYLOAD_FIELD,
    REQUESTS_STREAM,
    JsonHandlerBase,
    ensure_schema,
    get_db_conn,
    get_redis_client,
    http_json,
    is_monday,
    load_policy,
    load_request_config,
    load_slices,
    model_bundle_hash,
    parse_entry_id,
    parse_iso_date,
    run_http_server,
    sha256_file,
    utc_now_iso,
    verify_model_dir,
    week_monday,
)


def _canonical_json(obj: Any) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _validation_path() -> Path:
    vdir = Path(os.environ.get("HW6_VALIDATION_DIR", "/validation"))
    p = vdir / "validation.json"
    if p.is_file():
        return p
    idir = Path(os.environ.get("HW6_INPUT_DIR", "/input"))
    return idir / "validation.json"


def _models_dir() -> Path:
    return Path(os.environ.get("HW6_MODELS_DIR", "/models"))


def _input_dir() -> Path:
    return Path(os.environ.get("HW6_INPUT_DIR", "/input"))


def _model_host_url() -> str:
    return os.environ.get("MODEL_HOST_CONTROL_URL", "http://model-host:8099")


def _worker_url() -> str:
    return os.environ.get("WORKER_CONTROL_URL", "http://stream-worker:8083")


def _monitor_url() -> str:
    return os.environ.get("MONITOR_URL", "http://monitor:8084")


def _reload_components() -> dict[str, dict[str, str]]:
    try:
        code, data = http_json("POST", f"{_model_host_url()}/reload", body={}, timeout=5.0)
        if code == 200 and isinstance(data, dict):
            return data.get("components", {})
    except Exception:
        pass
    try:
        code, data = http_json("GET", f"{_model_host_url()}/components", timeout=5.0)
        if code == 200 and isinstance(data, dict):
            return data.get("components", {})
    except Exception:
        pass
    return {}


def _groups_ready(r: Any) -> bool:
    for stream in (EVENTS_STREAM, REQUESTS_STREAM):
        try:
            groups = r.xinfo_groups(stream)
            if not any(g.get("name") == CONSUMER_GROUP for g in groups):
                return False
        except Exception:
            return False
    return True


def _recompute_stream_status(conn, r: Any) -> dict[str, Any]:
    cur = conn.cursor()
    cur.execute(
        """
        SELECT now_date, closed_until,
               received_total, invalid_events, conflicts, closed_past_rejected,
               duplicates, attributed_new, requests_invalid, requests_conflict,
               forecasts_written
        FROM hw6_state WHERE id = 1
        """
    )
    row = cur.fetchone()
    pending_counts = {}
    watermarks = {}
    for stream, key in ((EVENTS_STREAM, "events"), (REQUESTS_STREAM, "requests")):
        cnt = 0
        min_pending = None
        try:
            summary = r.xpending(stream, CONSUMER_GROUP)
            cnt = int(summary["pending"]) if isinstance(summary, dict) else int(summary[0])
            if cnt > 0:
                min_id = summary["min"] if isinstance(summary, dict) else summary[1]
                if min_id:
                    min_pending = parse_entry_id(str(min_id))
        except Exception:
            cnt = 0
        pending_counts[key] = cnt
        if min_pending is None:
            cur.execute(
                """
                SELECT entry_id FROM hw6_entry_journal
                WHERE stream_name = %s
                ORDER BY entry_ms DESC, entry_seq DESC LIMIT 1
                """,
                (stream,),
            )
        else:
            cur.execute(
                """
                SELECT entry_id FROM hw6_entry_journal
                WHERE stream_name = %s
                  AND (entry_ms < %s OR (entry_ms = %s AND entry_seq < %s))
                ORDER BY entry_ms DESC, entry_seq DESC LIMIT 1
                """,
                (stream, min_pending[0], min_pending[0], min_pending[1]),
            )
        wrow = cur.fetchone()
        watermarks[key] = str(wrow[0]) if wrow else "0-0"

    return {
        "now": str(row[0]),
        "closed_until": str(row[1]),
        "events_pending": pending_counts["events"],
        "requests_pending": pending_counts["requests"],
        "received_total": int(row[2]),
        "invalid_events": int(row[3]),
        "conflicts": int(row[4]),
        "closed_past_rejected": int(row[5]),
        "duplicates": int(row[6]),
        "attributed_new": int(row[7]),
        "requests_invalid": int(row[8]),
        "requests_conflict": int(row[9]),
        "forecasts_written": int(row[10]),
        "last_event_id": watermarks["events"],
        "last_request_id": watermarks["requests"],
    }


def _check_trusted_fixture(model_name: str, model_version: str) -> bool:
    cand_manifest = _input_dir() / "candidates" / "manifest.json"
    if not cand_manifest.is_file():
        return False
    try:
        doc = json.loads(cand_manifest.read_text(encoding="utf-8"))
    except Exception:
        return False
    entry = None
    for item in doc.get("candidates", []):
        if item.get("model_name") == model_name and item.get("model_version") == model_version:
            entry = item
            break
    if not entry or entry.get("role") != "fixture":
        return False
    mdir = _models_dir() / model_name / model_version
    if not mdir.is_dir():
        return False
    for fname, meta in entry.get("files", {}).items():
        fpath = mdir / fname
        if not fpath.is_file():
            return False
        if sha256_file(fpath) != meta.get("sha256"):
            return False
        if "bytes" in meta and fpath.stat().st_size != meta["bytes"]:
            return False
    return True


def _map_record_vector(
    target_order: list[str], val_order: list[str], rec: dict[str, Any]
) -> list[float] | None:
    if target_order == val_order:
        return [float(x) for x in rec["features"]]
    fmap = dict(zip(val_order, rec["features"]))
    as_of_d = date.fromisoformat(rec["as_of"])
    ang = 2.0 * math.pi * (as_of_d.month - 1) / 12.0
    fmap["month_sin"] = math.sin(ang)
    fmap["month_cos"] = math.cos(ang)
    out: list[float] = []
    for k in target_order:
        if k not in fmap:
            return None
        out.append(float(fmap[k]))
    return out


def _evaluate_candidate(
    conn,
    candidate_model_name: str,
    candidate_version: str,
    evaluation_id: str,
    raw_payload: dict[str, Any],
) -> tuple[int, dict[str, Any]]:
    payload_canon = _canonical_json(raw_payload)
    cur = conn.cursor()
    cur.execute("SELECT payload_json, response_json FROM hw6_evaluations WHERE evaluation_id = %s", (evaluation_id,))
    ex = cur.fetchone()
    if ex is not None:
        if str(ex[0]) == payload_canon:
            return 200, json.loads(ex[1])
        return 409, {"error": {"code": "conflict", "message": f"evaluation_id {evaluation_id} already used with different payload"}}

    cur.execute("SELECT active_model_name, active_model_version, state_id FROM hw6_state WHERE id = 1")
    act_m, act_v, state_id = cur.fetchone()
    if not act_m or not act_v:
        return 503, {"error": {"code": "not_ready", "message": "no active model"}}

    cand_dir = _models_dir() / candidate_model_name / candidate_version
    act_dir = _models_dir() / act_m / act_v
    if not cand_dir.is_dir():
        return 404, {"error": {"code": "model_not_found", "message": f"{candidate_model_name}/{candidate_version} not found"}}

    policy = load_policy()
    delta = float(policy["delta"])
    val_path = _validation_path()
    if not val_path.is_file():
        return 200, _save_eval_result(
            conn, evaluation_id, payload_canon, candidate_model_name, candidate_version,
            act_m, act_v, state_id, delta, "", "", "", "reject", None, None, "evaluation_error",
        )
    val_hash = sha256_file(val_path)
    val_doc = json.loads(val_path.read_text(encoding="utf-8"))
    val_order = list(val_doc["schema"]["feature_order"])
    records = val_doc["records"]

    ok_cand, _cm, _cerr = verify_model_dir(cand_dir)
    if not ok_cand:
        resp = _save_eval_result(
            conn, evaluation_id, payload_canon, candidate_model_name, candidate_version,
            act_m, act_v, state_id, delta, "", "", val_hash, "reject", None, None, "missing_artifact",
        )
        return 200, resp

    cand_hash = model_bundle_hash(cand_dir)
    act_hash = model_bundle_hash(act_dir) if act_dir.is_dir() else ""

    # Schema compatibility check
    try:
        cand_order = list(json.loads((cand_dir / "schema.json").read_text(encoding="utf-8"))["feature_order"])
        act_order = list(json.loads((act_dir / "schema.json").read_text(encoding="utf-8"))["feature_order"])
    except Exception as exc:
        return 409, {"error": {"code": "incompatible_model", "message": f"bad schema.json: {exc}"}}

    if records:
        if _map_record_vector(cand_order, val_order, records[0]) is None:
            return 409, {"error": {"code": "incompatible_model", "message": "candidate schema incompatible with system inputs"}}
        if _map_record_vector(act_order, val_order, records[0]) is None:
            return 409, {"error": {"code": "incompatible_model", "message": "active schema incompatible with system inputs"}}

    comps = _reload_components()
    cand_addr = comps.get(candidate_model_name, {}).get(candidate_version)
    act_addr = comps.get(act_m, {}).get(act_v)
    if not cand_addr or not act_addr:
        return 503, {"error": {"code": "model_unavailable", "message": "model component not available"}}

    def score_component(addr: str, order: list[str]) -> tuple[str, float | None]:
        errs = []
        for rec in records:
            vec = _map_record_vector(order, val_order, rec)
            if vec is None:
                return "incompatible_model", None
            try:
                code, data = http_json("POST", f"http://{addr}/predict", body={"features": vec}, timeout=3.0)
            except Exception:
                return "model_unavailable", None
            if code == 409:
                return "incompatible_model", None
            if code == 422:
                return "nan_value", None
            if code != 200 or not isinstance(data, dict) or not isinstance(data.get("value"), (int, float)):
                return "model_unavailable", None
            v = float(data["value"])
            if not math.isfinite(v) or v < 0.0:
                return "nan_value", None
            errs.append(abs(v - float(rec["fact"])))
        return "ok", (sum(errs) / len(errs) if errs else 0.0)

    c_st, mae_cand = score_component(cand_addr, cand_order)
    if c_st == "model_unavailable":
        return 503, {"error": {"code": "model_unavailable", "message": "candidate component unavailable"}}
    if c_st == "incompatible_model":
        return 409, {"error": {"code": "incompatible_model", "message": "candidate rejected schema"}}
    if c_st == "nan_value":
        resp = _save_eval_result(
            conn, evaluation_id, payload_canon, candidate_model_name, candidate_version,
            act_m, act_v, state_id, delta, cand_hash, act_hash, val_hash, "reject", None, None, "nan_value",
        )
        return 200, resp

    a_st, mae_act = score_component(act_addr, act_order)
    if a_st == "model_unavailable":
        return 503, {"error": {"code": "model_unavailable", "message": "active component unavailable"}}
    if a_st == "incompatible_model":
        return 409, {"error": {"code": "incompatible_model", "message": "active rejected schema"}}
    if a_st == "nan_value":
        resp = _save_eval_result(
            conn, evaluation_id, payload_canon, candidate_model_name, candidate_version,
            act_m, act_v, state_id, delta, cand_hash, act_hash, val_hash, "reject", mae_cand, None, "evaluation_error",
        )
        return 200, resp

    if mae_cand is not None and mae_act is not None and mae_cand <= (mae_act - delta) + 1e-9:
        decision = "admit"
        reason = None
    else:
        decision = "reject"
        reason = "delta_not_met"

    resp = _save_eval_result(
        conn, evaluation_id, payload_canon, candidate_model_name, candidate_version,
        act_m, act_v, state_id, delta, cand_hash, act_hash, val_hash, decision, mae_cand, mae_act, reason,
    )
    return 200, resp


def _save_eval_result(
    conn,
    evaluation_id: str,
    payload_canon: str,
    model_name: str,
    candidate_version: str,
    active_model_name: str,
    active_version: str,
    state_id: str,
    delta: float,
    candidate_hash: str,
    active_hash: str,
    validation_hash: str,
    decision: str,
    mae_candidate: float | None,
    mae_active: float | None,
    reason: str | None,
) -> dict[str, Any]:
    resp = {
        "evaluation_id": evaluation_id,
        "model_name": model_name,
        "candidate_version": candidate_version,
        "active_model_name": active_model_name,
        "active_version": active_version,
        "decision": decision,
        "mae_candidate": mae_candidate,
        "mae_active": mae_active,
        "delta": delta,
        "reason": reason,
    }
    resp_json = json.dumps(resp, ensure_ascii=False)
    cur = conn.cursor()
    cur.execute(
        """
        INSERT INTO hw6_evaluations
        (evaluation_id, payload_json, model_name, candidate_version, active_model_name, active_version,
         state_id, delta, candidate_hash, active_hash, validation_hash, decision,
         mae_candidate, mae_active, reason, response_json, created_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """,
        (
            evaluation_id,
            payload_canon,
            model_name,
            candidate_version,
            active_model_name,
            active_version,
            state_id,
            delta,
            candidate_hash,
            active_hash,
            validation_hash,
            decision,
            mae_candidate,
            mae_active,
            reason,
            resp_json,
            utc_now_iso(),
        ),
    )
    cur.execute("UPDATE hw6_state SET last_evaluation_json = %s WHERE id = 1", (resp_json,))
    conn.commit()
    return resp


def _run_retrain(conn, trigger: str) -> dict[str, Any]:
    policy = load_policy()
    if not policy.get("retrain_enabled", True):
        return {
            "run_id": None,
            "model_name": None,
            "candidate_version": None,
            "evaluation_id": None,
            "decision": "reject",
            "reason": "retrain_disabled",
        }

    models_root = _models_dir()
    work_dir = models_root / f".work_{uuid.uuid4().hex[:10]}"
    tmp_in = Path(tempfile.mkdtemp(prefix="hw6-retrain-in-"))
    try:
        (tmp_in / "train").mkdir(parents=True, exist_ok=True)
        shutil.copy2(_input_dir() / "request.json", tmp_in / "request.json")
        shutil.copy2(_input_dir() / "slices.json", tmp_in / "slices.json")

        # Gather validation (slice, week) exclusions so training never sees validation facts
        val_exclude: set[tuple[str, str]] = set()
        val_p = _validation_path()
        if val_p.is_file():
            try:
                vdoc = json.loads(val_p.read_text(encoding="utf-8"))
                for rec in vdoc.get("records", []):
                    val_exclude.add((rec["slice"], rec["as_of"]))
            except Exception:
                pass

        cur = conn.cursor()
        cur.execute("SELECT now_date, closed_until FROM hw6_state WHERE id = 1")
        now_s, closed_s = cur.fetchone()
        mature_cutoff = min(date.fromisoformat(now_s), date.fromisoformat(closed_s))

        cur.execute(
            """
            SELECT first_event_id, zone_id, event_date, trip_count, slice_name, week_start
            FROM hw6_daily_zone
            WHERE event_date < %s
            ORDER BY event_date, zone_id
            """,
            (mature_cutoff.isoformat(),),
        )
        matured_rows = []
        for eid, zid, ed, tc, sl, wk in cur.fetchall():
            wk_end = date.fromisoformat(wk) + timedelta(days=7)
            if wk_end <= mature_cutoff and (sl, wk) not in val_exclude:
                matured_rows.append({"event_id": eid, "zone_id": int(zid), "date": ed, "trip_count": int(tc)})

        out_events = tmp_in / "train" / "events.jsonl"
        _, _, zone_to_slice = load_slices(_input_dir())
        seen_pairs: set[tuple[int, str]] = set()
        merged_rows: list[dict[str, Any]] = []

        src_ev = _input_dir() / "train" / "events.jsonl"
        src_gz = _input_dir() / "train" / "events.jsonl.gz"
        if src_ev.is_file() or src_gz.is_file():
            import gzip as _gzip
            opener = (lambda p: _gzip.open(p, "rt", encoding="utf-8")) if not src_ev.is_file() else (lambda p: p.open("r", encoding="utf-8"))
            src_path = src_ev if src_ev.is_file() else src_gz
            with opener(src_path) as rf:
                for line in rf:
                    line = line.strip()
                    if not line:
                        continue
                    ev = json.loads(line)
                    zid = ev.get("zone_id")
                    ed = ev.get("date")
                    if isinstance(zid, int) and isinstance(ed, str) and zid in zone_to_slice:
                        wk = week_monday(date.fromisoformat(ed)).isoformat()
                        if (zone_to_slice[zid], wk) in val_exclude:
                            continue
                        key = (zid, ed)
                        if key not in seen_pairs:
                            seen_pairs.add(key)
                            merged_rows.append(ev)

        for ev in matured_rows:
            key = (ev["zone_id"], ev["date"])
            if key not in seen_pairs:
                seen_pairs.add(key)
                merged_rows.append(ev)

        with out_events.open("w", encoding="utf-8") as f:
            for ev in merged_rows:
                f.write(json.dumps(ev) + "\n")

        work_dir.mkdir(parents=True, exist_ok=True)
        env = os.environ.copy()
        env["HW6_INPUT_DIR"] = str(tmp_in)
        env["HW6_MODEL_OUT"] = str(models_root)
        env["HW6_WORK_DIR"] = str(work_dir)
        env["HW6_TRAIN_TRIGGER"] = trigger
        env["HW6_PUBLISH_DIRECT"] = "0"
        env["HW6_SKIP_PUBLISH"] = "1"

        proc = subprocess.run(
            ["python", "-m", "hw6_app.train"],
            env=env,
            capture_output=True,
            text=True,
            timeout=300,
        )
        if proc.returncode != 0:
            return {
                "run_id": None,
                "model_name": None,
                "candidate_version": None,
                "evaluation_id": None,
                "decision": "reject",
                "reason": "training_failed",
            }

        # Expect exactly one <model_name>/<version>/ dir in work_dir
        found_dirs = [
            vdir
            for mdir in work_dir.iterdir()
            if mdir.is_dir() and not mdir.name.startswith(".")
            for vdir in mdir.iterdir()
            if vdir.is_dir() and not vdir.name.startswith(".")
        ]
        if len(found_dirs) != 1:
            return {
                "run_id": None,
                "model_name": None,
                "candidate_version": None,
                "evaluation_id": None,
                "decision": "reject",
                "reason": "training_failed",
            }
        stage_dir = found_dirs[0]
        ok_stage, manifest, _err = verify_model_dir(stage_dir)
        if not ok_stage or manifest is None:
            return {
                "run_id": None,
                "model_name": None,
                "candidate_version": None,
                "evaluation_id": None,
                "decision": "reject",
                "reason": "training_failed",
            }
        mname = str(manifest["model_name"])
        mver = str(manifest["model_version"])
        run_id = manifest.get("run_id")
        if mname != stage_dir.parent.name or mver != stage_dir.name:
            return {
                "run_id": None,
                "model_name": None,
                "candidate_version": None,
                "evaluation_id": None,
                "decision": "reject",
                "reason": "training_failed",
            }

        dest_parent = models_root / mname
        dest_parent.mkdir(parents=True, exist_ok=True)
        dest_dir = dest_parent / mver
        if dest_dir.exists():
            return {
                "run_id": None,
                "model_name": None,
                "candidate_version": None,
                "evaluation_id": None,
                "decision": "reject",
                "reason": "training_failed",
            }
        os.replace(stage_dir, dest_dir)
        _reload_components()

        eval_id = f"ev-{uuid.uuid4().hex[:10]}"
        eval_code, eval_data = _evaluate_candidate(
            conn,
            mname,
            mver,
            eval_id,
            {"model_name": mname, "candidate_version": mver, "evaluation_id": eval_id},
        )
        if eval_code == 409:
            return {
                "run_id": run_id,
                "model_name": mname,
                "candidate_version": mver,
                "evaluation_id": None,
                "decision": "reject",
                "reason": "incompatible_schema",
            }
        if eval_code == 503:
            return {
                "run_id": run_id,
                "model_name": mname,
                "candidate_version": mver,
                "evaluation_id": None,
                "decision": "reject",
                "reason": "incomplete_evaluation",
            }
        if eval_code != 200:
            return {
                "run_id": run_id,
                "model_name": mname,
                "candidate_version": mver,
                "evaluation_id": None,
                "decision": "reject",
                "reason": "evaluation_error",
            }
        return {
            "run_id": run_id,
            "model_name": mname,
            "candidate_version": mver,
            "evaluation_id": eval_data["evaluation_id"],
            "decision": eval_data["decision"],
            "reason": eval_data["reason"],
            "mae_candidate": eval_data.get("mae_candidate"),
            "mae_active": eval_data.get("mae_active"),
        }
    except Exception:
        return {
            "run_id": None,
            "model_name": None,
            "candidate_version": None,
            "evaluation_id": None,
            "decision": "reject",
            "reason": "training_failed",
        }
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)
        shutil.rmtree(tmp_in, ignore_errors=True)


def _check_auto_retrain_needed(conn, report: dict[str, Any]) -> bool:
    policy = load_policy()
    if not policy.get("retrain_enabled", True):
        return False
    min_matured = int(policy["min_matured"])
    q_thresh = float(policy["quality_threshold"])

    cur = conn.cursor()
    cur.execute("SELECT now_date, closed_until, active_model_name, active_model_version FROM hw6_state WHERE id = 1")
    now_s, closed_s, act_m, act_v = cur.fetchone()
    if not act_m or not act_v:
        return False

    q_active = report.get("quality", {}).get("by_version", {}).get(act_m, {}).get(act_v)
    if not q_active or q_active.get("mae") is None or float(q_active["mae"]) <= q_thresh:
        return False

    req_cfg = load_request_config()
    eval_from = date.fromisoformat(req_cfg.get("eval_from", req_cfg["observed_from"]))
    now_d = date.fromisoformat(now_s)
    closed_d = date.fromisoformat(closed_s)
    win_start = now_d - timedelta(days=90)

    cur.execute(
        """
        SELECT target_week_start, target_week_end
        FROM hw6_forecasts
        WHERE model_name = %s AND model_version = %s
        """,
        (act_m, act_v),
    )
    window_matured = 0
    for ws, we in cur.fetchall():
        ws_d = date.fromisoformat(ws)
        we_d = date.fromisoformat(we)
        if ws_d >= eval_from and win_start <= ws_d < now_d and now_d >= we_d and closed_d >= we_d:
            window_matured += 1
    return window_matured >= min_matured


def main() -> None:
    ensure_schema()
    r = get_redis_client()
    slices_order, slices_map, _ = load_slices()
    port = int(os.environ.get("GATEWAY_PORT", "8080"))

    class GatewayHandler(JsonHandlerBase):
        def do_GET(self):
            parsed = urllib.parse.urlparse(self.path)
            path = parsed.path
            qs = urllib.parse.parse_qs(parsed.query, keep_blank_values=True)

            if path == "/live":
                self.send_json(200, {"status": "ok"})
                return

            if path == "/health":
                if not _groups_ready(r):
                    self.send_json(503, {"status": "not_ready"})
                    return
                conn = get_db_conn()
                try:
                    cur = conn.cursor()
                    cur.execute("SELECT active_model_name, active_model_version FROM hw6_state WHERE id = 1")
                    act_m, act_v = cur.fetchone()
                finally:
                    conn.close()
                if not act_m or not act_v:
                    self.send_json(503, {"status": "not_ready"})
                    return
                comps = _reload_components()
                if not comps.get(act_m, {}).get(act_v):
                    self.send_json(503, {"status": "not_ready"})
                    return
                self.send_json(200, {"status": "ok", "model_name": act_m, "model_version": act_v})
                return

            if path == "/stream/status":
                conn = get_db_conn()
                try:
                    self.send_json(200, _recompute_stream_status(conn, r))
                finally:
                    conn.close()
                return

            if path == "/stream/rejections":
                limit_str = qs.get("limit", ["100"])[0]
                try:
                    limit = int(limit_str)
                except ValueError:
                    self.send_error_json(400, "invalid_request", "limit must be int")
                    return
                if limit < 1 or limit > 1000:
                    self.send_error_json(400, "invalid_request", "limit out of range 1..1000")
                    return
                kind_f = qs.get("kind", [None])[0]
                if kind_f is not None and kind_f not in ("event", "request"):
                    self.send_error_json(400, "invalid_request", "invalid kind")
                    return
                reason_f = qs.get("reason", [None])[0]
                if reason_f is not None and reason_f not in ALL_REJECTION_REASONS:
                    self.send_error_json(400, "invalid_request", "invalid reason")
                    return
                before_f = qs.get("before", [None])[0]
                before_tuple = None
                if before_f is not None:
                    parts = before_f.split(":")
                    if len(parts) != 2 or parts[1] not in ("event", "request"):
                        self.send_error_json(400, "invalid_request", "invalid before cursor")
                        return
                    try:
                        bms, bseq = parse_entry_id(parts[0])
                    except ValueError:
                        self.send_error_json(400, "invalid_request", "invalid before cursor id")
                        return
                    before_tuple = (bms, bseq, parts[1])

                conds = []
                params: list[Any] = []
                if kind_f is not None:
                    conds.append("kind = %s")
                    params.append(kind_f)
                if reason_f is not None:
                    conds.append("reason = %s")
                    params.append(reason_f)
                if before_tuple is not None:
                    bms, bseq, bkind = before_tuple
                    conds.append(
                        "(entry_ms < %s OR (entry_ms = %s AND entry_seq < %s) "
                        "OR (entry_ms = %s AND entry_seq = %s AND kind > %s))"
                    )
                    params.extend([bms, bms, bseq, bms, bseq, bkind])
                where_sql = ("WHERE " + " AND ".join(conds)) if conds else ""
                sql = f"""
                    SELECT entry_id, kind, reason, event_id, request_id, detail, at
                    FROM hw6_rejections
                    {where_sql}
                    ORDER BY entry_ms DESC, entry_seq DESC, kind ASC
                    LIMIT %s
                """
                params.append(limit)
                conn = get_db_conn()
                try:
                    cur = conn.cursor()
                    cur.execute(sql, tuple(params))
                    items = [
                        {
                            "id": row[0],
                            "kind": row[1],
                            "reason": row[2],
                            "event_id": row[3],
                            "request_id": row[4],
                            "detail": row[5],
                            "at": row[6],
                        }
                        for row in cur.fetchall()
                    ]
                    self.send_json(200, {"rejections": items})
                finally:
                    conn.close()
                return

            if path.startswith("/forecasts/"):
                rid = urllib.parse.unquote(path[len("/forecasts/") :])
                conn = get_db_conn()
                try:
                    cur = conn.cursor()
                    cur.execute(
                        """
                        SELECT request_id, slice, target_week_start, target_week_end, status,
                               value, model_name, model_version, educational_now, created_at
                        FROM hw6_forecasts WHERE request_id = %s
                        """,
                        (rid,),
                    )
                    row = cur.fetchone()
                    if row is not None:
                        self.send_json(
                            200,
                            {
                                "request_id": row[0],
                                "slice": row[1],
                                "target_week_start": row[2],
                                "target_week_end": row[3],
                                "status": row[4],
                                "value": float(row[5]),
                                "model_name": row[6],
                                "model_version": row[7],
                                "educational_now": row[8],
                                "created_at": row[9],
                            },
                        )
                        return
                    cur.execute("SELECT 1 FROM hw6_request_choices WHERE request_id = %s", (rid,))
                    if cur.fetchone() is not None:
                        self.send_json(200, {"request_id": rid, "status": "pending"})
                        return
                    self.send_error_json(404, "forecast_not_found", f"forecast {rid} not found")
                finally:
                    conn.close()
                return

            if path == "/facts":
                sl = qs.get("slice", [None])[0]
                wk_s = qs.get("week", [None])[0]
                wk_d = parse_iso_date(wk_s)
                if not sl or sl not in slices_map or wk_d is None or not is_monday(wk_d):
                    self.send_error_json(400, "invalid_request", "valid slice and Monday week required")
                    return
                conn = get_db_conn()
                try:
                    cur = conn.cursor()
                    cur.execute("SELECT now_date, closed_until FROM hw6_state WHERE id = 1")
                    now_s, closed_s = cur.fetchone()
                    cur.execute(
                        """
                        SELECT COALESCE(SUM(trip_count), 0)
                        FROM hw6_daily_zone
                        WHERE slice_name = %s AND week_start = %s
                        """,
                        (sl, wk_d.isoformat()),
                    )
                    demand = int(cur.fetchone()[0])
                    wk_end = wk_d + timedelta(days=7)
                    matured = (date.fromisoformat(now_s) >= wk_end) and (date.fromisoformat(closed_s) >= wk_end)
                    self.send_json(
                        200,
                        {
                            "slice": sl,
                            "week": wk_d.isoformat(),
                            "demand": demand,
                            "matured": matured,
                            "label": demand if matured else None,
                        },
                    )
                finally:
                    conn.close()
                return

            if path == "/model":
                conn = get_db_conn()
                try:
                    cur = conn.cursor()
                    cur.execute(
                        """
                        SELECT active_model_name, active_model_version, activation_id, state_id,
                               last_evaluation_json, last_rollback_json, failure_streak,
                               previous_version, previous_model_name
                        FROM hw6_state WHERE id = 1
                        """
                    )
                    row = cur.fetchone()
                    self.send_json(
                        200,
                        {
                            "model_name": row[0],
                            "model_version": row[1],
                            "activation_id": row[2],
                            "state_id": row[3],
                            "last_evaluation": json.loads(row[4]) if row[4] else None,
                            "last_rollback": json.loads(row[5]) if row[5] else None,
                            "failure_streak": int(row[6]),
                            "previous_version": row[7],
                            "previous_model_name": row[8],
                        },
                    )
                finally:
                    conn.close()
                return

            if path == "/model/components":
                comps = _reload_components()
                self.send_json(200, {"components": comps})
                return

            if path == "/admin/pause":
                code, data = http_json("GET", f"{_worker_url()}/admin/pause", timeout=5.0)
                self.send_json(code, data)
                return

            if path in ("/monitor/report", "/monitor/alerts"):
                code, data = http_json("GET", f"{_monitor_url()}{path}", timeout=15.0)
                self.send_json(code, data)
                return

            if path == "/metrics":
                code, data = http_json("GET", f"{_monitor_url()}/metrics", timeout=15.0)
                self.send_text(code, data if isinstance(data, str) else str(data))
                return

            self.send_error_json(404, "not_found", "unknown endpoint")

        def do_POST(self):
            parsed = urllib.parse.urlparse(self.path)
            path = parsed.path

            if path == "/admin/time":
                body, err = self.read_json_body()
                if err or not isinstance(body, dict) or set(body.keys()) != {"now", "closed_until"}:
                    self.send_error_json(400, "invalid_request", "exact keys now and closed_until required")
                    return
                new_now = parse_iso_date(body["now"])
                new_closed = parse_iso_date(body["closed_until"])
                if new_now is None or new_closed is None:
                    self.send_error_json(400, "invalid_request", "invalid date format")
                    return
                req_cfg = load_request_config()
                obs_until = date.fromisoformat(req_cfg["observed_until"])

                conn = get_db_conn()
                try:
                    cur = conn.cursor()
                    cur.execute("SELECT pg_advisory_xact_lock(606062)")
                    cur.execute("SELECT now_date, closed_until, since_received, since_invalid FROM hw6_state WHERE id = 1")
                    cur_now_s, cur_closed_s, s_rec, s_inv = cur.fetchone()
                    cur_now = date.fromisoformat(cur_now_s)
                    cur_closed = date.fromisoformat(cur_closed_s)
                    if (
                        new_now < cur_now
                        or new_closed < cur_closed
                        or new_closed > new_now
                        or new_now > obs_until
                    ):
                        conn.commit()
                        self.send_error_json(400, "invalid_request", "monotonicity or observed_until violated")
                        return

                    changed = (new_now != cur_now) or (new_closed != cur_closed)
                    if not changed:
                        conn.commit()
                        self.send_json(200, {"now": cur_now_s, "closed_until": cur_closed_s, "retrain": None})
                        return

                    cur.execute(
                        """
                        UPDATE hw6_state
                        SET now_date = %s, closed_until = %s, since_received = 0, since_invalid = 0
                        WHERE id = 1
                        """,
                        (new_now.isoformat(), new_closed.isoformat()),
                    )
                    conn.commit()

                    # Evaluate closing window & new state alerts synchronously before response
                    _mcode, rep = http_json(
                        "POST",
                        f"{_monitor_url()}/internal/evaluate_alerts",
                        body={
                            "close_window": True,
                            "window_received": int(s_rec),
                            "window_invalid": int(s_inv),
                        },
                        timeout=15.0,
                    )
                    retrain_res = None
                    if isinstance(rep, dict) and _check_auto_retrain_needed(conn, rep):
                        retrain_res = _run_retrain(conn, trigger="auto")

                    self.send_json(
                        200,
                        {
                            "now": new_now.isoformat(),
                            "closed_until": new_closed.isoformat(),
                            "retrain": retrain_res,
                        },
                    )
                finally:
                    conn.close()
                return

            if path == "/forecast":
                body, err = self.read_json_body()
                if (
                    err
                    or not isinstance(body, dict)
                    or set(body.keys()) != {"request_id", "slice", "as_of"}
                    or not all(isinstance(body[k], str) and len(body[k]) > 0 for k in ("request_id", "slice", "as_of"))
                ):
                    self.send_error_json(400, "invalid_request", "exact 3 non-empty string fields required")
                    return
                r.xadd(REQUESTS_STREAM, {PAYLOAD_FIELD: json.dumps(body, ensure_ascii=False)})
                self.send_json(202, {"request_id": body["request_id"], "status": "queued"})
                return

            if path == "/forecast/batch":
                body, err = self.read_json_body()
                if err or not isinstance(body, dict) or set(body.keys()) != {"items"} or not isinstance(body["items"], list):
                    self.send_error_json(400, "invalid_request", "body must be {'items': [...]}")
                    return
                items = body["items"]
                for item in items:
                    if (
                        not isinstance(item, dict)
                        or set(item.keys()) != {"request_id", "slice", "as_of"}
                        or not all(isinstance(item[k], str) and len(item[k]) > 0 for k in ("request_id", "slice", "as_of"))
                    ):
                        self.send_error_json(400, "invalid_request", "each item must have exact 3 non-empty string fields")
                        return

                batch_id = f"b-{uuid.uuid4().hex[:10]}"
                results = []
                conn = get_db_conn()
                try:
                    cur = conn.cursor()
                    seen_in_batch: dict[str, tuple[str, str]] = {}
                    for item in items:
                        rid = item["request_id"]
                        sl = item["slice"]
                        as_of = item["as_of"]
                        cur.execute(
                            "SELECT slice, as_of, completed FROM hw6_request_choices WHERE request_id = %s",
                            (rid,),
                        )
                        row = cur.fetchone()
                        if row is not None:
                            if str(row[0]) == sl and str(row[1]) == as_of:
                                status = "ok" if row[2] else "pending"
                            else:
                                status = "conflict"
                        elif rid in seen_in_batch:
                            if seen_in_batch[rid] == (sl, as_of):
                                status = "queued"
                            else:
                                status = "conflict"
                        else:
                            status = "queued"
                            seen_in_batch[rid] = (sl, as_of)
                        r.xadd(
                            REQUESTS_STREAM,
                            {PAYLOAD_FIELD: json.dumps(item, ensure_ascii=False), "batch_id": batch_id},
                        )
                        results.append({"request_id": rid, "status": status})
                finally:
                    conn.close()
                self.send_json(202, {"batch_id": batch_id, "results": results})
                return

            if path == "/admin/retrain":
                body, err = self.read_json_body(allow_empty=True)
                if err or not isinstance(body, dict) or len(body) != 0:
                    self.send_error_json(400, "invalid_request", "body must be empty object {}")
                    return
                conn = get_db_conn()
                try:
                    res = _run_retrain(conn, trigger="manual")
                    self.send_json(200, res)
                finally:
                    conn.close()
                return

            if path == "/admin/evaluate":
                body, err = self.read_json_body()
                if err or not isinstance(body, dict):
                    self.send_error_json(400, "invalid_request", "json object required")
                    return
                allowed = {"candidate_version", "evaluation_id", "model_name"}
                if not set(body.keys()).issubset(allowed) or "candidate_version" not in body or "evaluation_id" not in body:
                    self.send_error_json(400, "invalid_request", "candidate_version and evaluation_id required")
                    return
                if not isinstance(body["candidate_version"], str) or not isinstance(body["evaluation_id"], str):
                    self.send_error_json(400, "invalid_request", "fields must be strings")
                    return
                if "model_name" in body and not isinstance(body["model_name"], str):
                    self.send_error_json(400, "invalid_request", "model_name must be string")
                    return
                conn = get_db_conn()
                try:
                    mname = body.get("model_name")
                    if not mname:
                        cur = conn.cursor()
                        cur.execute("SELECT active_model_name FROM hw6_state WHERE id = 1")
                        act_m = cur.fetchone()[0]
                        mname = act_m or "demand-ridge"
                    code, data = _evaluate_candidate(conn, mname, body["candidate_version"], body["evaluation_id"], body)
                    self.send_json(code, data)
                finally:
                    conn.close()
                return

            if path == "/admin/activate":
                body, err = self.read_json_body()
                if err or not isinstance(body, dict):
                    self.send_error_json(400, "invalid_request", "json object required")
                    return
                allowed = {"model_name", "model_version", "activation_id", "evaluation_id", "initial"}
                if (
                    not set(body.keys()).issubset(allowed)
                    or not all(isinstance(body.get(k), str) and len(body[k]) > 0 for k in ("model_name", "model_version", "activation_id"))
                ):
                    self.send_error_json(400, "invalid_request", "model_name, model_version, activation_id required")
                    return
                if "initial" in body and body["initial"] is not True:
                    self.send_error_json(400, "invalid_request", "initial must be true if present")
                    return
                if "evaluation_id" in body and (not isinstance(body["evaluation_id"], str) or not body["evaluation_id"]):
                    self.send_error_json(400, "invalid_request", "evaluation_id must be non-empty string")
                    return
                if body.get("initial") is True and "evaluation_id" in body:
                    self.send_error_json(400, "invalid_request", "initial and evaluation_id are mutually exclusive")
                    return

                mname = body["model_name"]
                mver = body["model_version"]
                aid = body["activation_id"]
                ev_id = body.get("evaluation_id")
                is_initial = body.get("initial") is True
                payload_canon = _canonical_json(body)

                conn = get_db_conn()
                try:
                    cur = conn.cursor()
                    cur.execute("SELECT pg_advisory_xact_lock(606063)")
                    cur.execute("SELECT payload_json, response_json FROM hw6_activations WHERE activation_id = %s", (aid,))
                    ex = cur.fetchone()
                    if ex is not None:
                        conn.commit()
                        if str(ex[0]) == payload_canon:
                            self.send_json(200, json.loads(ex[1]))
                        else:
                            self.send_error_json(409, "conflict", f"activation_id {aid} used with different payload")
                        return

                    mdir = _models_dir() / mname / mver
                    if not mdir.is_dir():
                        conn.commit()
                        self.send_error_json(404, "model_not_found", f"model {mname}/{mver} not found")
                        return
                    ok_m, _man, _merr = verify_model_dir(mdir)
                    if not ok_m:
                        conn.commit()
                        self.send_error_json(409, "candidate_not_admitted", f"invalid model artifact: {_merr}")
                        return

                    cur.execute(
                        "SELECT active_model_name, active_model_version, state_id, active_epoch FROM hw6_state WHERE id = 1"
                    )
                    act_m, act_v, cur_state_id, act_epoch = cur.fetchone()

                    if is_initial:
                        if act_m is not None:
                            conn.commit()
                            self.send_error_json(409, "candidate_not_admitted", "initial activation not allowed when active version exists")
                            return
                    elif ev_id is None:
                        if not _check_trusted_fixture(mname, mver):
                            conn.commit()
                            self.send_error_json(409, "candidate_not_admitted", "evaluation_id required for non-fixture activation")
                            return
                    else:
                        cur.execute(
                            """
                            SELECT model_name, candidate_version, state_id, delta,
                                   candidate_hash, active_hash, validation_hash, decision
                            FROM hw6_evaluations WHERE evaluation_id = %s
                            """,
                            (ev_id,),
                        )
                        ev_row = cur.fetchone()
                        if ev_row is None:
                            conn.commit()
                            self.send_error_json(409, "candidate_not_admitted", f"unknown evaluation_id {ev_id}")
                            return
                        ev_m, ev_v, ev_state, ev_delta, ev_ch, ev_ah, ev_vh, ev_dec = ev_row
                        policy = load_policy()
                        cur_cand_hash = model_bundle_hash(mdir)
                        cur_act_hash = model_bundle_hash(_models_dir() / act_m / act_v) if (act_m and act_v) else ""
                        cur_val_hash = sha256_file(_validation_path()) if _validation_path().is_file() else ""
                        if (
                            ev_dec != "admit"
                            or ev_m != mname
                            or ev_v != mver
                            or ev_state != cur_state_id
                            or abs(float(ev_delta) - float(policy["delta"])) > 1e-9
                            or ev_ch != cur_cand_hash
                            or ev_ah != cur_act_hash
                            or ev_vh != cur_val_hash
                        ):
                            conn.commit()
                            self.send_error_json(409, "candidate_not_admitted", "evaluation invalid or stale")
                            return

                    _reload_components()
                    new_state_id = f"s-{uuid.uuid4().hex[:8]}"
                    new_epoch = int(act_epoch) + 1
                    prev_m = act_m
                    prev_v = act_v
                    armed = prev_m is not None and prev_v is not None

                    resp = {
                        "model_name": mname,
                        "model_version": mver,
                        "activation_id": aid,
                        "evaluation_id": ev_id,
                        "state_id": new_state_id,
                    }
                    cur.execute(
                        """
                        UPDATE hw6_state
                        SET active_model_name = %s,
                            active_model_version = %s,
                            activation_id = %s,
                            state_id = %s,
                            previous_model_name = %s,
                            previous_version = %s,
                            failure_streak = 0,
                            streak_epoch = %s,
                            active_epoch = %s,
                            auto_rollback_armed = %s
                        WHERE id = 1
                        """,
                        (mname, mver, aid, new_state_id, prev_m, prev_v, new_epoch, new_epoch, armed),
                    )
                    cur.execute(
                        """
                        INSERT INTO hw6_activations (activation_id, payload_json, response_json, created_at)
                        VALUES (%s, %s, %s, %s)
                        """,
                        (aid, payload_canon, json.dumps(resp, ensure_ascii=False), utc_now_iso()),
                    )
                    conn.commit()
                    self.send_json(200, resp)
                finally:
                    conn.close()
                return

            if path == "/admin/rollback":
                body, err = self.read_json_body()
                if (
                    err
                    or not isinstance(body, dict)
                    or set(body.keys()) != {"reason", "rollback_id"}
                    or not isinstance(body["reason"], str)
                    or not isinstance(body["rollback_id"], str)
                    or not body["rollback_id"]
                ):
                    self.send_error_json(400, "invalid_request", "exact string keys reason and rollback_id required")
                    return
                reason = body["reason"]
                rb_id = body["rollback_id"]
                payload_canon = _canonical_json(body)

                conn = get_db_conn()
                try:
                    cur = conn.cursor()
                    cur.execute("SELECT pg_advisory_xact_lock(606063)")
                    cur.execute("SELECT payload_json, response_json FROM hw6_rollbacks WHERE rollback_id = %s", (rb_id,))
                    ex = cur.fetchone()
                    if ex is not None:
                        conn.commit()
                        if str(ex[0]) == payload_canon:
                            self.send_json(200, json.loads(ex[1]))
                        else:
                            self.send_error_json(409, "conflict", f"rollback_id {rb_id} used with different payload")
                        return

                    cur.execute(
                        """
                        SELECT active_model_name, active_model_version, previous_model_name, previous_version, active_epoch
                        FROM hw6_state WHERE id = 1
                        """
                    )
                    act_m, act_v, prev_m, prev_v, act_epoch = cur.fetchone()
                    if not prev_m or not prev_v:
                        conn.commit()
                        self.send_error_json(409, "no_previous_version", "no previous version available for rollback")
                        return

                    new_state_id = f"s-{uuid.uuid4().hex[:8]}"
                    new_epoch = int(act_epoch) + 1
                    rb_obj = {
                        "rollback_id": rb_id,
                        "kind": "manual",
                        "reason": reason,
                        "from": {"model_name": act_m, "model_version": act_v},
                        "to": {"model_name": prev_m, "model_version": prev_v},
                        "at": utc_now_iso(),
                    }
                    resp = {
                        "rollback_id": rb_id,
                        "model_name": prev_m,
                        "model_version": prev_v,
                        "state_id": new_state_id,
                        "previous_version": act_v,
                        "previous_model_name": act_m,
                        "last_rollback": rb_obj,
                    }
                    cur.execute(
                        """
                        UPDATE hw6_state
                        SET active_model_name = %s,
                            active_model_version = %s,
                            previous_model_name = %s,
                            previous_version = %s,
                            state_id = %s,
                            failure_streak = 0,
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
                            new_epoch,
                            new_epoch,
                            json.dumps(rb_obj, ensure_ascii=False),
                        ),
                    )
                    cur.execute(
                        """
                        INSERT INTO hw6_rollbacks (rollback_id, payload_json, response_json, created_at)
                        VALUES (%s, %s, %s, %s)
                        """,
                        (rb_id, payload_canon, json.dumps(resp, ensure_ascii=False), utc_now_iso()),
                    )
                    conn.commit()
                    self.send_json(200, resp)
                finally:
                    conn.close()
                return

            if path in ("/admin/pause", "/admin/resume"):
                body, err = self.read_json_body(allow_empty=True)
                if err:
                    self.send_error_json(400, "invalid_request", err)
                    return
                code, data = http_json("POST", f"{_worker_url()}{path}", body=body, timeout=5.0)
                self.send_json(code, data)
                return

            if path.startswith("/monitor/alerts/") and path.endswith("/ack"):
                code, data = http_json("POST", f"{_monitor_url()}{path}", body={}, timeout=5.0)
                self.send_json(code, data)
                return

            self.send_error_json(404, "not_found", "unknown endpoint")

    server = run_http_server("0.0.0.0", port, GatewayHandler)
    server.serve_forever()


if __name__ == "__main__":
    main()
