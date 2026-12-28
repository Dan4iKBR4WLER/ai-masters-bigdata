# HW6 weekly taxi demand

The service forecasts Monday-to-Sunday pickup demand for the 43 slices in
`data/slices.json`. The source is NYC TLC yellow taxi trip data, public domain
under the NYC Open Data terms. The course ships daily zone totals. [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)

- Training uses the course training corpus from 2015-01-05 through 2017-01-01. The training input excludes the supplied admission weeks.
- The recommended development holdout is the six weeks from 2016-09-26 through 2016-10-31. The open proxy uses a synthetic year of weekly events and serves as a ranking reference.
- The course scores the fixed initial version over 52 weeks starting 2017-01-02. Forecasts use earlier weeks as history. Training targets stay before 2017-01-02.
- The calendar comes from the forecast date, using ISO weeks and Gregorian months. The runtime clock and policy come from the course request.

## Run locally

Run from `hw6/`. Choose a fresh stage directory and a separate model directory
when running several copies of the assignment.

```sh
stage=$(mktemp -d)
sh data/tools/stage_input.sh "$stage"
export HW6_INPUT_DIR="$stage/input" HW6_VALIDATION_DIR="$stage/validation"
export HW6_MODELS_DIR="$stage/models"
mkdir "$HW6_MODELS_DIR"
docker compose up -d --build
docker compose exec -T redis redis-cli XINFO GROUPS hw6:events
docker compose exec -T redis redis-cli XINFO GROUPS hw6:requests
docker compose exec -T worker python3 -m forecast6.train publish-initial
```

Wait for MLflow to be healthy before publishing the initial model. The last
command trains in a temporary directory, validates the bundle, moves it into
the model directory, and registers the completed run in MLflow. Use the
returned model name and version for initial activation.

```sh
curl -fsS -X POST localhost:8080/admin/activate -H 'Content-Type: application/json' \
  -d '{"model_name":"weekly-ridge","model_version":"1","activation_id":"initial-1","initial":true}'
curl -fsS localhost:8080/health
```

For fixture scenarios, copy the version directories from
`"$HW6_INPUT_DIR/candidates/"` into `"$HW6_MODELS_DIR"`. Activate the fixture
listed in the course candidate manifest using `POST /admin/activate` without
an evaluation ID. See [the open scenarios](data/SCENARIOS.md) for payloads and
the boundary wait. For a clean scenario reset, stop the stack with
`docker compose down -v` and use a fresh model directory. For restart
scenarios, keep the volumes and model directory and restart only the named
service. Remove the per-run stage directory when finished with it.

`python3 -m forecast6.train` stages one bundle in `HW6_WORK_DIR` (by default,
a temporary directory under `HW6_MODEL_OUT`), verifies it and atomically
publishes the version in `HW6_MODEL_OUT`. Online retraining supplies a work
directory and sets `HW6_STAGE_ONLY=1`: the worker verifies the bundle and
finishes the MLflow run before publishing. The gateway compares the candidate
with the active model through their prediction ports. Admission does not activate it.

## Runtime

The gateway, worker, and model host share one Python image. The gateway
handles service operations and exposes Prometheus metrics. The worker
consumes the two Redis streams independently. Its trainer endpoint reads a
filtered, read-only-as-input snapshot prepared by the gateway. The
validation file is mounted on the gateway. A model host listener serves each
version on its own port. `GET /model/components` resolves the current
addresses.

SQLite transactions serialize updates to the weekly totals, release state,
batch assignments, and results. The worker records an outcome before it
acknowledges the Redis entry. On restart it reclaims pending entries and
resumes from the journal. Prediction retries reuse the saved feature
vector and version. A blocked model port leaves its jobs pending while the
event stream continues.

Only the gateway is published. Compose healthchecks check service liveness.
Gateway `GET /health` also requires consumer groups and a loaded active
version. To inspect observability from inside the stack:

```sh
docker compose exec -T prometheus wget -qO- http://127.0.0.1:9090/api/v1/targets
docker compose exec -T grafana wget -qO- http://127.0.0.1:3000/api/dashboards/uid/hw6-forecast
curl -fsS localhost:8080/monitor/report
```

For operational procedures use [the runbook](runbook.md). From the repository
root, `sh check.sh HW6` checks the submission tree. Run the offline regression
tests from `hw6/` with `python3 -m unittest discover -s tests -v`. The open
scenarios exercise the running stack, and the course scores the held-out corpus.

## Model

The trained ridge model pools a level forecast across slices using recent
demand and the same week a year earlier. The level coefficient uses fixed
units of 100,000 trips and a regularization correction at a reference
weekly volume of approximately 67,000 trips. Five fitted corrections
capture lag disagreement, annual trend, and calendar seasonality. When
annual lag is unavailable the model uses recent demand for the seasonal
level. Initial training selects covered weeks with observed annual and
short lags so a gap in the input corpus cannot become a zero-demand target.
