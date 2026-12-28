import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import unittest
from http.client import HTTPConnection
from pathlib import Path
from urllib.error import HTTPError
from unittest.mock import patch

from forecast6.app import Gateway
from forecast6.common import APIError, Config, dump
from forecast6.http import server as http_server
from forecast6.models import ModelHost, file_info, verify_bundle, version_folder
from forecast6.releases import trainer_dispatch
from forecast6.state import State
from forecast6.train import fit as fit_ridge, publish, train
from forecast6.transport import Worker

DATA = Path(__file__).resolve().parents[1] / "data"
SLICE = "Zone 237: Upper East Side South"
FIXTURE = ("course-fixture", "1")
CANDIDATE = ("course-candidate", "2")


class Interrupted(Exception):
    pass


class FakeRedis:
    def __init__(self):
        self.acked = []
        self.pending = {}
        self.before_ack = None
        self.entries = {}

    def add(self, stream, entry, fields):
        self.entries[(stream, entry)] = fields
        self.pending[(stream, entry)] = 100

    def xack(self, stream, group, *entries):
        for entry in entries:
            if self.before_ack is not None:
                self.before_ack(stream, entry)
            self.acked.append((stream, entry))
            self.pending.pop((stream, entry), None)

    def xpending(self, stream, group):
        return {"pending": sum(s == stream for s, _ in self.pending)}

    def xpending_range(self, stream, group, start, end, count):
        return [{"time_since_delivered": idle} for (s, _), idle in self.pending.items() if s == stream][:count]

    def xautoclaim(self, stream, group, consumer, idle, cursor, count):
        return "0-0", [(entry, self.entries[(s, entry)]) for s, entry in self.pending if s == stream], []


class LocalRegistry:
    def __init__(self, models):
        self.models = models
        self.blocked = set()
        self.calls = []

    def address(self, name, version):
        return name, version

    def predict(self, address, features, request_id=None):
        self.calls.append((address, features, request_id))
        if address in self.blocked:
            raise APIError("model_unavailable", 503)
        _, _, _, predict = verify_bundle(version_folder(self.models, *address))
        return max(0.0, predict(features))


class Offline(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.models = self.root / "models"
        for name, version in (FIXTURE, CANDIDATE, ("course-candidate", "3")):
            shutil.copytree(DATA / "candidates" / name / version, self.models / name / version)
        with patch.dict(os.environ, {
            "HW6_INPUT_DIR": str(DATA), "HW6_VALIDATION_DIR": str(DATA), "HW6_MODEL_OUT": str(self.models),
        }):
            self.config = Config()
        self.path = self.root / "db"
        self.redis = FakeRedis()
        self.registry = LocalRegistry(self.models)
        for target in ("forecast6.releases.call_model", "forecast6.transport.call_model"):
            replacement = patch(target, self.registry.predict)
            replacement.start()
            self.addCleanup(replacement.stop)
        self.start()
        self.activate(FIXTURE, "fixture")

    def start(self):
        self.state = State(self.config, self.path)
        self.worker = Worker(self.state, self.registry, self.redis)
        self.gateway = Gateway(self.state, self.registry, self.redis)

    def post(self, url, body):
        return self.gateway.dispatch("POST", url, {}, body)[1]

    def get(self, url, **query):
        return self.gateway.dispatch("GET", url, query, {})[1]

    def activate(self, pair, key, evaluation=None):
        body = {"model_name": pair[0], "model_version": pair[1], "activation_id": key}
        if evaluation:
            body["evaluation_id"] = evaluation
        return self.post("/admin/activate", body)

    def evaluate(self, version, key):
        return self.post("/admin/evaluate", {
            "model_name": "course-candidate", "candidate_version": version, "evaluation_id": key,
        })

    def advance(self, now, closed_until=None):
        return self.post("/admin/time", {"now": now, "closed_until": closed_until or now})

    def event(self, entry, key, day, value):
        fields = {"payload": dump({"event_id": key, "zone_id": 237, "date": day, "trip_count": value})}
        self.redis.add("hw6:events", entry, fields)
        self.worker.process_events([(entry, fields)])

    def job(self, entry, key, week, batch=None):
        fields = {"payload": dump({"request_id": key, "slice": SLICE, "as_of": week})}
        if batch is not None:
            fields["batch_id"] = batch
        self.redis.add("hw6:requests", entry, fields)
        self.worker.process_request(entry, fields)

    def recover(self):
        self.start()
        self.post("/admin/resume", {})
        self.worker.recover("event")
        self.worker.recover("request")

    def test_batch_survives_pause_activation_and_restart(self):
        self.advance("2015-01-12", "2015-01-05")
        self.event("1-0", "early", "2015-01-06", 73)
        self.job("1-0", "r-a", "2015-01-12", "first")
        self.job("2-0", "r-a", "2015-01-12", "second")
        self.job("3-0", "r-a", "2015-01-19", "second")
        self.post("/admin/pause", {"point": "after_choice_write"})

        def crash_on_pause(kind):
            if self.worker.is_paused(kind):
                raise Interrupted

        with patch.object(self.worker, "wait_resume", crash_on_pause), self.assertRaises(Interrupted):
            self.job("4-0", "r-b", "2015-01-12", "second")
        self.assertEqual(self.get("/admin/pause")["detail"]["request_id"], "r-b")
        self.assertEqual(self.get("/forecasts/r-b"), {"request_id": "r-b", "status": "pending"})
        self.assertEqual(self.get("/stream/status")["last_request_id"], "3-0")
        self.assertEqual(self.evaluate("2", "ev")["decision"], "admit")
        self.activate(CANDIDATE, "release", "ev")
        self.event("2-0", "late", "2015-01-07", 100)
        self.recover()
        self.job("5-0", "r-c", "2015-01-12", "second")
        self.job("6-0", "r-d", "2015-01-12", "third")
        self.assertNotEqual(self.get("/forecasts/r-b")["value"], self.get("/forecasts/r-c")["value"])
        self.assertEqual(self.get("/forecasts/r-b")["value"], self.get("/forecasts/r-a")["value"])
        for request, pair in (("r-b", FIXTURE), ("r-c", FIXTURE), ("r-d", CANDIDATE)):
            result = self.get("/forecasts/" + request)
            self.assertEqual((result["model_name"], result["model_version"]), pair)
        self.assertEqual(self.get("/stream/status")["last_request_id"], "6-0")
        self.assertEqual(self.get("/stream/status")["requests_conflict"], 1)

    def test_result_and_event_state_are_durable_at_ack(self):
        def lose_process(stream, entry):
            raise Interrupted

        with patch.object(self.redis, "before_ack", lose_process), self.assertRaises(Interrupted):
            self.event("1-0", "first", "2015-01-05", 41)
        self.recover()
        self.assertEqual(self.get("/stream/status")["attributed_new"], 1)
        self.advance("2015-01-12")
        with patch.object(self.redis, "before_ack", lose_process), self.assertRaises(Interrupted):
            self.job("4-0", "r-persist", "2015-01-12")
        original = self.get("/forecasts/r-persist")
        self.recover()
        self.assertEqual(self.get("/forecasts/r-persist"), original)
        self.assertEqual(self.get("/stream/status")["forecasts_written"], 1)
        self.assertEqual(sum(call[2] == "r-persist" for call in self.registry.calls), 1)
        self.assertEqual(self.get("/stream/status")["requests_pending"], 0)

    def test_maturity_and_exposition(self):
        self.advance("2015-01-12")
        self.job("1-0", "r-label", "2015-01-12")
        self.advance("2015-01-19", "2015-01-12")
        self.assertIsNone(self.get("/facts", slice=SLICE, week="2015-01-12")["label"])
        self.assertNotIn('\nhw6_quality_mae{', self.get("/metrics"))
        self.event("1-0", "label-event", "2015-01-14", 50)
        self.advance("2015-01-19")
        self.assertEqual(self.get("/facts", slice=SLICE, week="2015-01-12")["label"], 50)
        quality = self.get("/monitor/report")["quality"]["by_version"][FIXTURE[0]][FIXTURE[1]]
        self.assertEqual((quality["n"], quality["mae"]), (1, 50.0))
        self.assertIn('hw6_quality_mae{model_name="course-fixture",version="1"} 50.0', self.get("/metrics"))

    def test_admission_threshold_and_stale_evaluations(self):
        better = self.evaluate("2", "ev-2")
        worse = self.evaluate("3", "ev-3")
        self.assertAlmostEqual(better["mae_candidate"], 2102.671825947132, places=5)
        self.assertAlmostEqual(better["mae_active"], 2631.405784130857, places=5)
        self.assertEqual(worse["reason"], "delta_not_met")
        self.assertEqual(self.evaluate("2", "ev-2"), better)
        with self.assertRaisesRegex(APIError, "conflict"):
            self.evaluate("3", "ev-2")
        self.activate(CANDIDATE, "release", "ev-2")
        self.post("/admin/rollback", {"reason": "test rollback", "rollback_id": "rollback"})
        with self.assertRaisesRegex(APIError, "candidate not admitted"):
            self.activate(CANDIDATE, "stale", "ev-2")

    def test_unavailable_version_retry_and_automatic_rollback(self):
        self.config.policy["rollback_failures"] = 2
        self.assertEqual(self.evaluate("2", "ev")["decision"], "admit")
        self.activate(CANDIDATE, "release", "ev")
        self.registry.blocked.add(CANDIDATE)
        self.job("1-0", "r-fail-1", "2015-01-05")
        self.worker.try_job("1-0")
        self.assertEqual(self.get("/model")["failure_streak"], 1)
        self.job("2-0", "r-fail-2", "2015-01-05")
        self.assertEqual(self.get("/model")["last_rollback"]["kind"], "automatic")
        self.job("3-0", "r-new", "2015-01-05")
        self.assertEqual(self.get("/forecasts/r-new")["model_name"], FIXTURE[0])
        self.assertEqual(self.get("/stream/status")["last_request_id"], "0-0")
        self.registry.blocked.clear()
        self.recover()
        self.assertEqual(self.get("/forecasts/r-fail-1")["model_name"], CANDIDATE[0])
        self.assertEqual(self.get("/stream/status")["last_request_id"], "3-0")
        calls = [c[:2] for c in self.registry.calls if c[2] == "r-fail-1"]
        self.assertGreaterEqual(len(calls), 3)
        self.assertTrue(all(call == calls[0] for call in calls))

    def test_pinned_schema_orders_model_features(self):
        pair = ("reordered", "1")
        folder = self.models / pair[0] / pair[1]
        folder.mkdir(parents=True)
        (folder / "weights.json").write_text(dump({"bias": 0.0, "coefficients": [1.0, 10.0]}))
        (folder / "schema.json").write_text(dump({"feature_order": ["lag_2", "lag_1"]}))
        (folder / "manifest.json").write_text(dump({
            "model_name": pair[0], "model_version": pair[1],
            "files": {name: file_info(folder / name) for name in ("weights.json", "schema.json")},
        }))
        with self.state.transaction() as db:
            active = self.state.get(db, "model")
            self.state.transition(db, active, pair, "test-layout", ["lag_2", "lag_1"], armed=True)
        self.advance("2015-01-19", "2015-01-05")
        self.event("1-0", "previous", "2015-01-06", 120)
        self.event("2-0", "recent", "2015-01-13", 3)
        self.job("1-0", "r-layout", "2015-01-19")
        self.assertEqual(self.registry.calls[-1], (pair, [120.0, 3.0], "r-layout"))
        self.assertEqual(self.get("/forecasts/r-layout")["value"], 150.0)

    def test_recovered_job_resets_current_failure_streak(self):
        self.config.policy["rollback_failures"] = 2
        self.evaluate("2", "ev")
        self.activate(CANDIDATE, "release", "ev")
        self.registry.blocked.add(CANDIDATE)
        self.job("1-0", "first-failure", "2015-01-05")
        self.worker.try_job("1-0")
        self.assertEqual(self.get("/model")["failure_streak"], 1)
        self.registry.blocked.clear()
        self.worker.try_job("1-0")
        self.assertEqual(self.get("/forecasts/first-failure")["status"], "ok")
        self.assertEqual(self.get("/model")["failure_streak"], 0)
        self.job("2-0", "first-success", "2015-01-05")
        self.assertEqual(self.get("/model")["failure_streak"], 0)
        self.registry.blocked.add(CANDIDATE)
        self.job("3-0", "second-failure", "2015-01-05")
        self.job("4-0", "third-failure", "2015-01-05")
        self.assertEqual(self.get("/model")["last_rollback"]["kind"], "automatic")

    def test_metrics_keep_mature_versions_in_one_family(self):
        self.job("1-0", "first-version", "2015-01-05")
        self.evaluate("2", "ev")
        self.activate(CANDIDATE, "release", "ev")
        self.job("2-0", "second-version", "2015-01-05")
        self.advance("2015-01-12")
        lines = [line.split("{", 1)[0] for line in self.get("/metrics").splitlines()]
        start = lines.index("hw6_quality_mae")
        self.assertEqual(lines[start:start + 2], ["hw6_quality_mae"] * 2)
        self.assertEqual(lines.count("hw6_quality_mae"), 2)

    def test_course_candidate_cannot_be_initial(self):
        with self.state.transaction() as db:
            active = self.state.get(db, "model")
            active.update(model_name=None, model_version=None)
            self.state.put(db, "model", active)
        with self.assertRaisesRegex(APIError, "candidate not admitted"):
            self.post("/admin/activate", {"model_name": CANDIDATE[0], "model_version": CANDIDATE[1],
                                         "activation_id": "initial", "initial": True})

    def test_retrain_preserves_incompatible_schema_from_trainer_http(self):
        self.gateway.releases.staging = self.root / "staging"
        failure = HTTPError("http://worker/fit", 409, "Conflict", {},
                            io.BytesIO(b'{"error":{"code":"incompatible_model"}}'))
        with (patch.object(self.gateway.releases, "build_training_input"),
              patch("forecast6.releases.http_json", side_effect=failure)):
            self.assertEqual(self.post("/admin/retrain", {})["reason"], "incompatible_schema")

    def test_training_pairs_and_publication_before_serving(self):
        source = self.root / "input"
        (source / "train").mkdir(parents=True)
        request = {"observed_from": "2015-01-05", "train_from": "2015-01-05",
                   "observed_until": "2015-01-19", "training_selection": {"online_pairs": [["A", "2015-01-12"]]}}
        (source / "request.json").write_text(dump(request))
        (source / "slices.json").write_text(dump({"slices": {"A": [237], "B": [238]}}))
        events = [{"zone_id": 237, "date": "2015-01-05", "trip_count": 41},
                  {"zone_id": 238, "date": "2015-01-05", "trip_count": 12}]
        (source / "train/events.jsonl").write_text("\n".join(map(dump, events)))
        work = self.root / "work"
        with patch("forecast6.train.fit", wraps=fit_ridge) as fit:
            folder = train(source, self.models, work)
        self.assertEqual([fact for _, fact in fit.call_args.args[0]], [41, 12, 0])
        destination = self.models / folder.parent.name / folder.name

        def verify_before_rename(manifest, trigger):
            self.assertFalse(destination.exists())
            raise OSError("tracking unavailable")

        with patch("forecast6.train.register_run", side_effect=verify_before_rename), self.assertRaises(OSError):
            publish(work, self.models, "manual")
        self.assertTrue(folder.exists())
        self.assertFalse(destination.exists())

    def test_manual_retrain_stages_publishes_and_completes_admission(self):
        input_dir = self.root / "input"
        (input_dir / "train").mkdir(parents=True)
        for name in ("request.json", "slices.json"):
            shutil.copyfile(DATA / name, input_dir / name)
        (input_dir / "train/events.jsonl").write_text(
            dump({"event_id": "initial-day", "zone_id": 237, "date": "2015-01-05", "trip_count": 41}) + "\n"
        )
        self.config.input = input_dir
        stage = self.root / "staging"
        self.gateway.releases.staging = stage
        dispatcher = trainer_dispatch(self.config)

        def train_locally(url, per_call, data):
            staged = stage / data["job"] / "input"
            self.assertFalse((staged / "validation.json").exists())
            return dispatcher("POST", "/fit", {}, data)[1]

        with (
            patch.dict(os.environ, {"HW6_TRAIN_STAGE": str(stage)}),
            patch("forecast6.releases.http_json", train_locally),
            patch("forecast6.train.register_run", return_value="mlflow-test-run") as track,
        ):
            result = self.post("/admin/retrain", {})
        track.assert_called_once()
        self.assertEqual(track.call_args.args[1], "manual")
        self.assertEqual(result["run_id"], "mlflow-test-run")
        self.assertEqual(result["candidate_version"], "1")
        self.assertEqual(result["decision"], "reject")
        active = self.get("/model")
        self.assertEqual(active["model_name"], FIXTURE[0])
        self.assertEqual(active["last_evaluation"]["evaluation_id"], result["evaluation_id"])
        bundle = self.models / result["model_name"] / result["candidate_version"]
        self.assertEqual(sorted(p.name for p in bundle.iterdir()), ["manifest.json", "ridge.json", "schema.json"])
        self.assertEqual(list(stage.iterdir()), [])

    def test_policy_windows_alert_ack_and_disabled_training(self):
        self.config.policy.update(min_matured=1, quality_threshold=5, retrain_enabled=False)
        self.job("1-0", "r-bad", "2015-01-05")
        self.event("1-0", "fact", "2015-01-06", 50)
        with patch.object(self.gateway.releases, "build_training_input", side_effect=AssertionError):
            self.assertIsNone(self.advance("2015-01-12")["retrain"])
            self.assertEqual(self.post("/admin/retrain", {})["reason"], "retrain_disabled")
        alert = self.get("/monitor/alerts")["alerts"][0]
        self.assertEqual(alert["kind"], "quality")
        route = f"/monitor/alerts/{alert['id']}/ack"
        self.assertEqual(self.post(route, {}), self.post(route, {}))
        self.get("/monitor/report")
        alerts = self.get("/monitor/alerts")["alerts"]
        self.assertEqual([item["status"] for item in alerts], ["open", "acknowledged"])

    def test_optional_null_fields_for_activate_evaluate_and_pause(self):
        # Initial activation with explicit evaluation_id: null on a trained model
        source = self.root / "input-opt"
        (source / "train").mkdir(parents=True)
        for name in ("request.json", "slices.json"):
            shutil.copyfile(DATA / name, source / name)
        (source / "train/events.jsonl").write_text(
            dump({"event_id": "opt-1", "zone_id": 237, "date": "2015-01-05", "trip_count": 41}) + "\n"
        )
        work = self.root / "work-opt"
        folder = train(source, self.models, work)
        dest = self.models / folder.parent.name / folder.name
        dest.parent.mkdir(parents=True, exist_ok=True)
        folder.rename(dest)
        with self.state.transaction() as db:
            active = self.state.get(db, "model")
            active.update(model_name=None, model_version=None)
            self.state.put(db, "model", active)
        activated = self.post("/admin/activate", {
            "model_name": folder.parent.name, "model_version": folder.name,
            "activation_id": "init-null-ev", "initial": True, "evaluation_id": None,
        })
        self.assertEqual(activated["model_name"], folder.parent.name)
        self.assertIsNone(activated["evaluation_id"])
        # Fixture activation with initial: false and evaluation_id: null
        fixture_act = self.post("/admin/activate", {
            "model_name": FIXTURE[0], "model_version": FIXTURE[1],
            "activation_id": "fx-null-ev", "initial": False, "evaluation_id": None,
        })
        self.assertEqual(fixture_act["model_name"], FIXTURE[0])
        # Evaluate with explicit model_name: null defaults to MODEL_NAME
        evaluated = self.post("/admin/evaluate", {
            "model_name": None, "candidate_version": folder.name, "evaluation_id": "ev-null-name",
        })
        self.assertEqual(evaluated["model_name"], folder.parent.name)
        # Pause with optional kind: null or matching kind for non-after_receive point
        self.assertEqual(
            self.post("/admin/pause", {"point": "after_choice_write", "kind": None})["kind"],
            "forecast",
        )
        self.assertEqual(
            self.post("/admin/pause", {"point": "after_choice_write", "kind": "forecast"})["kind"],
            "forecast",
        )
        with self.assertRaisesRegex(APIError, "invalid request"):
            self.post("/admin/pause", {"point": "after_choice_write", "kind": "event"})
        with self.assertRaisesRegex(APIError, "invalid request"):
            self.post("/admin/activate", {
                "model_name": FIXTURE[0], "model_version": FIXTURE[1],
                "activation_id": "bad-both", "initial": True, "evaluation_id": "ev-1",
            })

    def test_nogroup_keeps_health_503_but_allows_metrics(self):
        def missing_group(*args, **kwargs):
            raise RuntimeError("NOGROUP No such key 'hw6:events' or consumer group 'hw6-workers'")

        with patch.object(self.redis, "xpending", side_effect=missing_group):
            status, body = self.gateway.dispatch("GET", "/health", {}, {})
            self.assertEqual(status, 503)
            self.assertEqual(body, {"status": "not_ready"})
            status, metrics = self.gateway.dispatch("GET", "/metrics", {}, {})
            self.assertEqual(status, 200)
            self.assertIn('hw6_pending{stream="events"} 0', metrics)

    def test_http_supports_head_and_chunked_post(self):
        srv = http_server("127.0.0.1", 0, lambda m, p, q, b: (200, {"method": m, "path": p, "body": b}))
        thread = threading.Thread(target=srv.serve_forever, daemon=True)
        thread.start()
        try:
            host, port = srv.server_address
            conn = HTTPConnection(host, port, timeout=5)
            conn.request("HEAD", "/health")
            resp = conn.getresponse()
            self.assertEqual(resp.status, 200)
            self.assertEqual(resp.read(), b"")
            conn.close()

            conn = HTTPConnection(host, port, timeout=5)
            payload = b'{"hello":"world"}'
            chunked = f"{len(payload):x}\r\n".encode() + payload + b"\r\n0\r\n\r\n"
            conn.putrequest("POST", "/echo")
            conn.putheader("Transfer-Encoding", "chunked")
            conn.putheader("Content-Type", "application/json")
            conn.endheaders()
            conn.send(chunked)
            resp = conn.getresponse()
            self.assertEqual(resp.status, 200)
            self.assertIn(b'"hello":"world"', resp.read())
            conn.close()
        finally:
            srv.shutdown()
            srv.server_close()

    def test_verify_bundle_and_components_tolerate_extra_keys_and_broken_bundles(self):
        # Extra metadata key inside manifest.json files[name] is accepted.
        extra_dir = self.models / "extra-meta" / "1"
        shutil.copytree(self.models / FIXTURE[0] / FIXTURE[1], extra_dir)
        manifest_path = extra_dir / "manifest.json"
        manifest = json.loads(manifest_path.read_text())
        manifest["model_name"] = "extra-meta"
        manifest["files"]["weights.json"]["role"] = "fixture"
        manifest_path.write_text(dump(manifest))
        _, schema, signature, predict = verify_bundle(extra_dir, load=True)
        self.assertEqual(len(schema), 11)
        self.assertEqual(set(signature["weights.json"]), {"sha256", "bytes"})
        self.assertGreaterEqual(predict([0.0] * 11), 0.0)

        # ModelHost /components skips a bundle that raises an unexpected error.
        host = ModelHost(self.models)
        broken = self.models / "broken-bundle" / "1"
        broken.mkdir(parents=True)
        (broken / "manifest.json").write_text("{}")
        orig_register = host.register

        def flaky_register(name, version):
            if name == "broken-bundle":
                raise RuntimeError("unexpected host failure")
            return orig_register(name, version)

        with patch.object(host, "register", side_effect=flaky_register):
            # Also patch server() so no real listening ports are opened.
            class DummyServer:
                def serve_forever(self):
                    pass

            with patch("forecast6.models.server", return_value=DummyServer()):
                status, body = host.dispatch("GET", "/components", {}, {})
        self.assertEqual(status, 200)
        self.assertIn("course-fixture", body["components"])
        self.assertIn("extra-meta", body["components"])
        self.assertNotIn("broken-bundle", body["components"])

    def test_activate_tolerates_extra_keys_and_malformed_candidates_manifest(self):
        # Train our own model bundle first.
        source = self.root / "input-malformed"
        (source / "train").mkdir(parents=True)
        (source / "candidates").mkdir(parents=True)
        for name in ("request.json", "slices.json"):
            shutil.copyfile(DATA / name, source / name)
        (source / "train/events.jsonl").write_text(
            dump({"event_id": "m-1", "zone_id": 237, "date": "2015-01-05", "trip_count": 41}) + "\n"
        )
        # Write a malformed candidates/manifest.json (missing "candidates" key).
        (source / "candidates/manifest.json").write_text(dump({"unexpected": 123}))
        work = self.root / "work-malformed"
        folder = train(source, self.models, work)
        dest = self.models / folder.parent.name / folder.name
        dest.parent.mkdir(parents=True, exist_ok=True)
        folder.rename(dest)

        self.config.input = source
        with self.state.transaction() as db:
            active = self.state.get(db, "model")
            active.update(model_name=None, model_version=None)
            self.state.put(db, "model", active)
        # Initial activation with extra optional key succeeds despite malformed candidates/manifest.json.
        activated = self.post("/admin/activate", {
            "model_name": folder.parent.name, "model_version": folder.name,
            "activation_id": "init-extra", "initial": True, "source": "checker",
        })
        self.assertEqual(activated["model_name"], folder.parent.name)
        # Same activation_id with different extra field raises 409 conflict.
        with self.assertRaisesRegex(APIError, "conflict"):
            self.post("/admin/activate", {
                "model_name": folder.parent.name, "model_version": folder.name,
                "activation_id": "init-extra", "initial": True, "source": "other",
            })

    def test_initial_training_without_work_dir_preserves_existing_models(self):
        env = {**os.environ, "HW6_INPUT_DIR": str(DATA), "HW6_MODEL_OUT": str(self.models)}
        env.pop("HW6_WORK_DIR", None)
        env.pop("HW6_STAGE_ONLY", None)
        original = {p: p.read_bytes() for p in self.models.rglob("*") if p.is_file()}
        subprocess.run([sys.executable, "-m", "forecast6.train"], env=env,
                       cwd=Path(__file__).resolve().parents[1], check=True, timeout=30)
        verify_bundle(self.models / "weekly-ridge" / "1")
        self.assertFalse(list(self.models.glob(".staging-*")))
        self.assertEqual(original, {p: p.read_bytes() for p in original})

    def test_verify_bundle_supports_symlinks_and_weights_schema_variants(self):
        # 1. Symlinked files inside a bundle directory are accepted if valid.
        sym_dir = self.models / "course-fixture" / "9"
        sym_dir.mkdir(parents=True)
        src_dir = self.models / FIXTURE[0] / FIXTURE[1]
        for fname in ("weights.json", "schema.json"):
            os.symlink(src_dir / fname, sym_dir / fname)
        m = json.loads((src_dir / "manifest.json").read_text())
        m["model_version"] = "9"
        # Also test sha256-only dict entry (without bytes) and string sha256 entry.
        m["files"]["weights.json"] = {"sha256": m["files"]["weights.json"]["sha256"]}
        m["files"]["schema.json"] = m["files"]["schema.json"]["sha256"]
        (sym_dir / "manifest.json").write_text(dump(m))
        _, schema, _, predict = verify_bundle(sym_dir, load=True)
        self.assertEqual(len(schema), 11)
        self.assertGreaterEqual(predict([0.0] * 11), 0.0)

        # 2. weights.json with intercept + dict weights keyed by feature name.
        alt_dir = self.models / "alt-linear" / "1"
        alt_dir.mkdir(parents=True)
        (alt_dir / "schema.json").write_text(dump({"feature_order": ["lag_1", "lag_2"]}))
        (alt_dir / "weights.json").write_text(dump({"intercept": 5.0, "weights": {"lag_2": 3.0, "lag_1": 2.0}}))
        (alt_dir / "manifest.json").write_text(dump({
            "model_name": "alt-linear", "model_version": "1",
            "files": {n: file_info(alt_dir / n) for n in ("weights.json", "schema.json")},
        }))
        _, _, _, predict_alt = verify_bundle(alt_dir, load=True)
        self.assertAlmostEqual(predict_alt([10.0, 4.0]), 37.0)

    def test_train_entrypoint_publishes_to_model_out_unless_stage_only(self):
        source = self.root / "input-pub"
        (source / "train").mkdir(parents=True)
        for name in ("request.json", "slices.json"):
            shutil.copyfile(DATA / name, source / name)
        (source / "train/events.jsonl").write_text(
            dump({"event_id": "pub-1", "zone_id": 237, "date": "2015-01-05", "trip_count": 41}) + "\n"
        )
        out = self.root / "out-models"
        out.mkdir()
        work = out / ".work"
        env = {
            **os.environ,
            "HW6_INPUT_DIR": str(source),
            "HW6_MODEL_OUT": str(out),
            "HW6_WORK_DIR": str(work),
            "HW6_DB": str(self.root / "no-db.sqlite"),
        }
        env.pop("HW6_STAGE_ONLY", None)
        hw6_root = Path(__file__).resolve().parents[1]
        res1 = subprocess.run([sys.executable, "-m", "forecast6.train"], cwd=hw6_root, env=env, check=True, capture_output=True, text=True)
        self.assertIn("Published model bundle: weekly-ridge/1", res1.stdout)
        self.assertFalse(work.exists())
        bundle1 = out / "weekly-ridge" / "1"
        manifest1 = json.loads((bundle1 / "manifest.json").read_text())
        for fname in ("ridge.json", "schema.json"):
            self.assertEqual(manifest1["files"][fname]["bytes"], manifest1["files"][fname]["size"])
        verify_bundle(bundle1, load=True)

        # Second run increments version to 2 without overwriting 1.
        res2 = subprocess.run([sys.executable, "-m", "forecast6.train"], cwd=hw6_root, env=env, check=True, capture_output=True, text=True)
        self.assertIn("Published model bundle: weekly-ridge/2", res2.stdout)
        verify_bundle(out / "weekly-ridge" / "2", load=True)

        # HW6_STAGE_ONLY=1 leaves bundle in work_dir and does not create version 3 in model_out.
        env_stage = {**env, "HW6_STAGE_ONLY": "1"}
        res3 = subprocess.run([sys.executable, "-m", "forecast6.train"], cwd=hw6_root, env=env_stage, check=True, capture_output=True, text=True)
        self.assertIn("Staged model bundle: weekly-ridge/3", res3.stdout)
        self.assertTrue((work / "weekly-ridge" / "3" / "manifest.json").is_file())
        self.assertFalse((out / "weekly-ridge" / "3").exists())


if __name__ == "__main__":
    unittest.main()
