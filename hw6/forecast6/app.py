import json
import logging
import sys
from uuid import uuid4

from .common import APIError, Config, STREAMS, WEEK, dump, parse_date, require, shape, strings
from .http import server
from .models import CONTROL_PORT, ModelHost, Registry
from .monitor import Monitor
from .releases import Releases, trainer_dispatch
from .state import State
from .transport import EMPTY_PAUSE, POINTS, Worker, pause_view, redis_client, stream_health


LOG = logging.getLogger(__name__)


class Gateway:
    def __init__(self, state, registry, redis):
        self.state = state
        self.registry = registry
        self.redis = redis
        self.monitor = Monitor(state)
        self.releases = Releases(state, registry)

    def forecasts(self, body, batch=False):
        if batch:
            require(shape(body, "items") and isinstance(body["items"], list))
            items = body["items"]
        else:
            items = [body]
        require(all(strings(item, "request_id slice as_of") for item in items))
        batch_id = uuid4().hex if batch else None
        results = []
        with self.state.transaction(write=False) as db, self.redis.pipeline(transaction=True) as pipe:
            for item in items:
                request_id = item["request_id"]
                fields = {"payload": dump(item)}
                if batch:
                    fields["batch_id"] = batch_id
                pipe.xadd(STREAMS["request"], fields)
                status = "queued"
                if batch:
                    prior = self.state.job(db, request_id)
                    if prior:
                        if not self.state.same_job(prior, item):
                            status = "conflict"
                        else:
                            status = "ok" if prior["result"] else "pending"
                results.append({"request_id": request_id, "status": status})
            pipe.execute()
        return {"batch_id": batch_id, "results": results} if batch else results[0]

    def readiness(self):
        try:
            stream_health(self.redis, require_groups=True)
            with self.state.transaction(write=False) as db:
                active = self.state.model(db)
            name, version = active["model_name"], active["model_version"]
            if version is not None:
                self.registry.address(name, version)
                return 200, {"status": "ok", "model_name": name, "model_version": version}
        except Exception as exc:
            LOG.debug("Readiness check not ready: %s", exc)
        return 503, {"status": "not_ready"}

    def get(self, path, query):
        if path == "/live":
            return 200, {"status": "ok"}
        if path == "/health":
            return self.readiness()
        if path == "/model/components":
            return 200, {"components": self.registry.components()}
        health = (
            stream_health(self.redis, require_groups=False)
            if path in ("/monitor/report", "/metrics", "/stream/status") else None
        )
        with self.state.transaction(write=path == "/monitor/report") as db:
            if path == "/stream/status":
                result = self.state.status(db, health)
            elif path == "/stream/rejections":
                result = {"rejections": self.state.rejections(db, query)}
            elif path.startswith("/forecasts/"):
                key = path.removeprefix("/forecasts/")
                job = self.state.job(db, key)
                if job is None:
                    raise APIError("forecast_not_found", 404)
                result = json.loads(job["result"]) if job["result"] else {"request_id": key, "status": "pending"}
            elif path == "/facts":
                require(shape(query, "slice week") and query["slice"] in self.state.config.slices)
                day = parse_date(query["week"])
                require(day.weekday() == 0)
                end = day + WEEK
                fact = self.state.demand(db, query["slice"], query["week"])
                matured = end.isoformat() <= self.state.get(db, "closed_until")
                result = {**query, "demand": fact, "matured": matured, "label": fact if matured else None}
            elif path == "/monitor/report":
                result = self.monitor.make_report(db, health, evaluate=True)[0]
            elif path == "/monitor/alerts":
                result = {"alerts": self.monitor.alerts(db)}
            elif path == "/metrics":
                result = self.monitor.metrics(db, health)
            elif path == "/model":
                result = self.state.model(db)
            elif path == "/admin/pause":
                result = pause_view(self.state, db)
            else:
                raise APIError("invalid_request")
        return 200, result

    def post(self, path, body):
        if path == "/forecast":
            return 202, self.forecasts(body)
        if path == "/forecast/batch":
            return 202, self.forecasts(body, batch=True)
        if path == "/admin/evaluate":
            return 200, self.releases.evaluate(body)
        if path == "/admin/activate":
            return 200, self.releases.activate(body)
        if path == "/admin/retrain":
            require(shape(body, ""))
            return 200, self.releases.retrain("manual")
        if path == "/admin/time":
            require(strings(body, "now closed_until"))
            parse_date(body["now"])
            parse_date(body["closed_until"])
            with self.releases.lock:
                health = stream_health(self.redis, require_groups=False)
                with self.state.transaction() as db:
                    trigger = self.monitor.advance(db, body, health)
                enabled = self.state.config.policy.get("retrain_enabled", True)
                return 200, {**body, "retrain": self.releases.retrain("auto") if enabled and trigger else None}
        with self.state.transaction() as db:
            if path == "/admin/rollback":
                require(strings(body, "reason rollback_id"))
                result = self.state.rollback(db, "manual", body)
            elif path == "/admin/pause":
                require(isinstance(body, dict))
                point = body.get("point")
                require(isinstance(point, str))
                if point == "after_receive":
                    require(strings(body, "point kind") and body["kind"] in ("event", "forecast"))
                    kind = body["kind"]
                else:
                    require(point in POINTS and set(body) <= {"point", "kind"})
                    kind = POINTS[point]
                    require(body.get("kind") in (None, kind))
                result = {"armed": True, "kind": kind}
                self.state.put(db, "pause", {**EMPTY_PAUSE, **result, "point": point})
            elif path == "/admin/resume":
                require(shape(body, ""))
                self.state.put(db, "pause", EMPTY_PAUSE)
                result = {"status": "ok"}
            elif path.startswith("/monitor/alerts/") and path.endswith("/ack"):
                require(shape(body, ""))
                key = path.removeprefix("/monitor/alerts/").removesuffix("/ack")
                result = self.monitor.ack(db, key)
            else:
                raise APIError("invalid_request")
        return 200, result

    def dispatch(self, method, path, query, body):
        if path not in ("/stream/rejections", "/facts"):
            require(not query)
        try:
            if method == "GET":
                return self.get(path, query)
            return self.post(path, body)
        except OverflowError as exc:
            raise APIError("invalid_request") from exc


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    role, = sys.argv[1:]
    config = Config()
    if role == "model-host":
        server("0.0.0.0", CONTROL_PORT, ModelHost(config.models).dispatch).serve_forever()
        return
    state = State(config)
    registry = Registry(config.models)
    redis = redis_client()
    if role == "gateway":
        server("0.0.0.0", 8080, Gateway(state, registry, redis).dispatch).serve_forever()
    elif role == "worker":
        Worker(state, registry, redis).run()
        server("0.0.0.0", 8081, trainer_dispatch(config)).serve_forever()
    else:
        raise SystemExit(f"Unknown service role {role}")


if __name__ == "__main__":
    main()
