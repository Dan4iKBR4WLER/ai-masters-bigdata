import gzip
import json
import logging
import os
import shutil
import statistics
import subprocess
import sys
import tempfile
import threading
from pathlib import Path
from urllib.error import HTTPError
from uuid import uuid4

from .common import APIError, MODEL_NAME, ROOT, dump, monday, parse_date, read, require, strings
from .models import call_model, file_entry_matches, file_info, http_json, safe_part, verify_bundle, version_folder
from .train import SCORE_START, publish

LOG = logging.getLogger(__name__)


class Releases:
    def __init__(self, state, registry):
        self.state = state
        self.config = state.config
        self.registry = registry
        self.lock = threading.RLock()
        self.staging = Path(os.environ.get("HW6_TRAIN_STAGE", "/training"))

    def bundle(self, pair):
        return verify_bundle(version_folder(self.config.models, *pair), load=False)

    def fixture_file(self):
        return self.config.input / "candidates/manifest.json"

    def signature(self, active, target, validation_path):
        pair = (active["model_name"], active["model_version"])
        return {
            "state_id": active["state_id"], "delta": self.delta(),
            "validation": file_info(validation_path),
            "fixtures": file_info(self.fixture_file()) if self.fixture_file().is_file() else None,
            "active": self.bundle(pair)[2], "target": self.bundle(target)[2],
        }

    def delta(self):
        return read(self.config.input / "request.json").get("policy", {}).get("delta", self.config.policy["delta"])

    def evaluate(self, payload):
        require(isinstance(payload, dict))
        normalized = {k: v for k, v in payload.items() if not (k == "model_name" and v is None)}
        require(strings(normalized, "candidate_version evaluation_id")
                or strings(normalized, "model_name candidate_version evaluation_id"))
        name = normalized.get("model_name", MODEL_NAME)
        target = (name, payload["candidate_version"])
        key = payload["evaluation_id"]
        with self.lock:
            with self.state.transaction(write=False) as db:
                saved = self.state.operation(db, "evaluate", key, payload)
                active = self.state.get(db, "model")
            if saved:
                return saved

            pair = (active["model_name"], active["model_version"])
            result = {
                "evaluation_id": key, "model_name": name, "candidate_version": target[1],
                "active_model_name": pair[0], "active_version": pair[1], "delta": self.delta(),
                "mae_candidate": None, "mae_active": None, "decision": "reject", "reason": None,
            }
            signature = None
            try:
                candidate = self.bundle(target)
                if pair[0] is None:
                    raise APIError("model_unavailable", 503, "No active version to evaluate")
                baseline = self.bundle(pair)
                validation_path = self.config.validation
                signature = self.signature(active, target, validation_path)
                validation = read(validation_path)
                columns = validation["schema"]["feature_order"]
                records = validation["records"]
                for key_name, model_pair, bundle in (
                    ("mae_candidate", target, candidate), ("mae_active", pair, baseline),
                ):
                    address = self.registry.address(*model_pair)
                    _, schema, _ = bundle
                    if any(feature not in columns for feature in schema):
                        raise APIError("incompatible_model", 409)
                    indices = [columns.index(feature) for feature in schema]
                    result[key_name] = statistics.fmean(
                        abs(call_model(address, [row["features"][idx] for idx in indices]) - row["fact"])
                        for row in records
                    )
                if result["mae_candidate"] <= result["mae_active"] - result["delta"] + 1e-9:
                    result["decision"] = "admit"
                else:
                    result["reason"] = "delta_not_met"
            except APIError as exc:
                if exc.code in ("model_not_found", "incompatible_model", "model_unavailable"):
                    raise
                result["reason"] = exc.code
            except (OSError, ValueError, KeyError, TypeError, IndexError):
                LOG.exception("Evaluation failed for %s", target)
                result["reason"] = "evaluation_error"
            with self.state.transaction() as db:
                self.state.save_operation(db, "evaluate", key, payload, result, signature)
                latest = self.state.get(db, "model")
                latest["last_evaluation"] = result
                self.state.put(db, "model", latest)
            return result

    def course_entry(self, pair):
        path = self.fixture_file()
        if not path.is_file():
            return None
        try:
            raw = read(path)
            rows = raw.get("candidates") if isinstance(raw, dict) else raw
            if not isinstance(rows, list):
                return None
            for row in rows:
                if isinstance(row, dict) and (row.get("model_name"), row.get("model_version")) == pair:
                    return row
        except (OSError, ValueError, TypeError, KeyError):
            LOG.warning("Could not parse course candidates manifest at %s", path, exc_info=True)
        return None

    @staticmethod
    def files_match(expected_files, signature):
        if not isinstance(expected_files, dict):
            return False
        actual = {k: v for k, v in signature.items() if k != "manifest.json"}
        if set(expected_files) != set(actual):
            return False
        for name, expected in expected_files.items():
            if not file_entry_matches(expected, actual[name]):
                return False
        return True

    def activate(self, payload):
        require(isinstance(payload, dict))
        require(all(isinstance(payload.get(k), str) for k in ("model_name", "model_version", "activation_id")))
        initial = payload.get("initial", False)
        evaluation = payload.get("evaluation_id")
        require(isinstance(initial, bool))
        require(evaluation is None or isinstance(evaluation, str))
        require(not (initial and evaluation is not None))
        pair = (payload["model_name"], payload["model_version"])
        key = payload["activation_id"]
        with self.lock, self.state.transaction() as db:
            saved = self.state.operation(db, "activate", key, payload)
            if saved:
                return saved
            active = self.state.get(db, "model")
            if initial and active["model_version"] is not None:
                raise APIError("candidate_not_admitted", 409)
            version_folder(self.config.models, *pair)
            if evaluation is not None:
                row = db.execute(
                    "SELECT response,signature FROM operations WHERE kind='evaluate' AND id=?", (evaluation,),
                ).fetchone()
                response = json.loads(row["response"]) if row else {}
                if (
                    response.get("decision") != "admit"
                    or (response["model_name"], response["candidate_version"]) != pair
                    or not self.fresh(active, pair, row["signature"])
                ):
                    raise APIError("candidate_not_admitted", 409)
                _, schema, _ = self.bundle(pair)
            else:
                try:
                    _, schema, signature, _ = verify_bundle(version_folder(self.config.models, *pair))
                except APIError as exc:
                    if exc.code == "missing_artifact":
                        raise APIError("candidate_not_admitted", 409) from exc
                    raise
                entry = self.course_entry(pair)
                if initial:
                    allowed = entry is None and pair[0] == MODEL_NAME
                else:
                    allowed = (
                        isinstance(entry, dict) and entry.get("role") == "fixture"
                        and self.files_match(entry.get("files"), signature)
                    )
                if not allowed:
                    raise APIError("candidate_not_admitted", 409)

            self.state.transition(db, active, pair, key, schema, armed=True)
            result = {
                "model_name": pair[0], "model_version": pair[1], "activation_id": key,
                "evaluation_id": evaluation, "state_id": active["state_id"],
            }
            self.state.save_operation(db, "activate", key, payload, result)
            return result

    def fresh(self, active, pair, stored):
        try:
            return json.loads(stored) == self.signature(active, pair, self.config.validation)
        except (APIError, OSError, ValueError, KeyError):
            return False

    def build_training_input(self, target):
        target.mkdir()
        (target / "train").mkdir()
        shutil.copyfile(self.config.input / "slices.json", target / "slices.json")
        validation_path = self.config.validation
        validation = read(validation_path)["records"] if validation_path.is_file() else []
        excluded = {(row["slice"], row["as_of"]) for row in validation}
        with self.state.transaction(write=False) as db:
            closed = self.state.get(db, "closed_until")
            mature = {
                (row["slice"], row["week"]) for row in db.execute(
                    "SELECT DISTINCT slice,week FROM jobs WHERE result IS NOT NULL AND week_end<=? AND week<?",
                    (closed, SCORE_START.isoformat()),
                )
            } - excluded
            daily = list(db.execute(
                "SELECT zone,day,trips FROM daily WHERE day<? ORDER BY day,zone",
                (min(closed, SCORE_START.isoformat()),),
            )) if mature else []
        base = self.config.input / "train/events.jsonl"
        if base.is_file():
            opened = base.open()
        else:
            opened = gzip.open(base.with_suffix(".jsonl.gz"), "rt")
        with opened as source, (target / "train/events.jsonl").open("w") as out:
            for line in source:
                event = json.loads(line)
                slice_name = self.config.zones.get(event["zone_id"])
                if slice_name is None:
                    continue
                pair = (slice_name, monday(parse_date(event["date"])).isoformat())
                if pair not in excluded and pair not in mature:
                    out.write(line.rstrip("\n") + "\n")
            for zone, day, trips in daily:
                pair = (self.config.zones[zone], monday(parse_date(day)).isoformat())
                if pair in mature:
                    out.write(dump({"event_id": f"online-{zone}-{day}", "zone_id": zone, "date": day, "trip_count": trips}) + "\n")
        request = {
            **self.config.request,
            "training_selection": {
                "excluded_pairs": sorted(excluded),
                "online_pairs": sorted(mature),
            },
        }
        (target / "request.json").write_text(dump(request) + "\n")

    def retrain(self, trigger):
        result = {
            "run_id": None, "model_name": None, "candidate_version": None, "evaluation_id": None,
            "decision": "reject", "reason": "retrain_disabled",
        }
        if not self.config.policy.get("retrain_enabled", True):
            return result
        with self.lock:
            try:
                self.staging.mkdir(parents=True, exist_ok=True)
                with tempfile.TemporaryDirectory(prefix="job-", dir=self.staging) as job:
                    self.build_training_input(Path(job) / "input")
                    trainer = os.environ.get("HW6_TRAINER_URL", "http://worker:8081/fit")
                    result.update(http_json(
                        trainer, per_call=305, data={"job": Path(job).name, "trigger": trigger},
                    ))
            except (APIError, OSError, ValueError, KeyError, subprocess.SubprocessError) as exc:
                LOG.exception("Training failed")
                result["reason"] = "incompatible_schema" if incompatible_training(exc) else "training_failed"
                return result
            try:
                scored = self.evaluate({
                    "model_name": result["model_name"], "candidate_version": result["candidate_version"],
                    "evaluation_id": uuid4().hex,
                })
            except APIError as exc:
                result["reason"] = {
                    "incompatible_model": "incompatible_schema", "model_unavailable": "incomplete_evaluation",
                    "model_not_found": "missing_artifact",
                }.get(exc.code, "evaluation_error")
            else:
                result.update({key: scored[key] for key in ("evaluation_id", "decision", "reason")})
            return result


def incompatible_training(exc):
    if isinstance(exc, APIError):
        return exc.code == "incompatible_model"
    if isinstance(exc, HTTPError) and exc.code == 409:
        try:
            with exc:
                return json.load(exc)["error"]["code"] == "incompatible_model"
        except (ValueError, KeyError, TypeError, OSError):
            return False
    return False


def trainer_dispatch(config):
    lock = threading.Lock()

    def dispatch(method, path, query, payload):
        if method == "GET" and path == "/live":
            return 200, {"status": "ok"}
        require(method == "POST" and path == "/fit" and strings(payload, "job trigger"))
        job, trigger = payload["job"], payload["trigger"]
        require(safe_part(job) and job.startswith("job-") and trigger in ("auto", "manual"))
        source = Path(os.environ.get("HW6_TRAIN_STAGE", "/training")) / job / "input"
        require(source.is_dir())
        with lock, tempfile.TemporaryDirectory(prefix=".staging-", dir=config.models) as work:
            manifest = read(ROOT / "manifest.json")
            env = {
                "PATH": os.environ["PATH"], "PYTHONDONTWRITEBYTECODE": "1",
                "HW6_INPUT_DIR": str(source), "HW6_MODEL_OUT": str(config.models), "HW6_WORK_DIR": work,
                "HW6_STAGE_ONLY": "1",
            }
            subprocess.run(manifest["train_entrypoint"], shell=True, env=env, cwd=ROOT, check=True, timeout=300)
            return 200, publish(Path(work), config.models, trigger)

    return dispatch
