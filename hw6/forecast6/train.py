import gzip
import json
import math
import os
from contextlib import nullcontext, suppress
import statistics
import sys
import tempfile
import time
from collections import defaultdict
from datetime import date
from pathlib import Path

from .common import FEATURES, MODEL_NAME, WEEK, dump, monday, parse_date, read, vector, weeks
from .models import file_info, http_json, verify_bundle

SCORE_START = date(2017, 1, 2)


def weekly_history(source, zones, start, end):
    opener = gzip.open if source.suffix == ".gz" else open
    totals = defaultdict(int)
    seen = set()
    with opener(source, "rt") as lines:
        for line in lines:
            event = json.loads(line)
            day = parse_date(event["date"])
            zone = event["zone_id"]
            pair = (day, zone)
            if start <= day < end and zone in zones and pair not in seen:
                totals[(zones[zone], monday(day))] += event["trip_count"]
                seen.add(pair)
    return totals


def design(features):
    lag1, _, _, _, lag52, ma4, _, _, sine, cosine, trend = features
    seasonal_level = lag52 or ma4
    level = (0.35 * lag1 + 0.25 * ma4 + 0.40 * seasonal_level) / 100_000
    return (
        level, (lag1 - ma4) / 100_000, (seasonal_level - ma4) / 100_000,
        level * (trend - 1.5), level * sine, level * cosine,
    )


def solve(matrix, target):
    rows = [list(row) + [value] for row, value in zip(matrix, target)]
    for i, row in enumerate(rows):
        divisor = row[i]
        row[:] = [item / divisor for item in row]
        for j, other in enumerate(rows):
            if i != j:
                multiplier = other[i]
                other[:] = [a - multiplier * b for a, b in zip(other, row)]
    return [row[-1] for row in rows]


def fit(rows):
    levels, *contrasts = zip(*(design(features) for features, _ in rows))
    facts = [fact for _, fact in rows]

    # Pool the level coefficient in fixed units. Debias ridge shrinkage
    # at a reference RMS weekly demand of sqrt(0.45) * 100,000 trips.
    level_penalty = 0.24
    reference_energy = 0.45
    cross_product = statistics.fmean(level * fact for level, fact in zip(levels, facts))
    energy = statistics.fmean(level * level for level in levels)
    gain = cross_product / (energy + level_penalty) * (1 + level_penalty / reference_energy)

    residuals = [fact - gain * level for fact, level in zip(facts, levels)]
    penalties = (0.0008, 0.001, 0.02, 0.02, 0.02)
    matrix = [
        [statistics.fmean(a * b for a, b in zip(left, right)) + (penalties[i] if i == j else 0)
         for j, right in enumerate(contrasts)]
        for i, left in enumerate(contrasts)
    ]
    target = [statistics.fmean(a * b for a, b in zip(col, residuals)) for col in contrasts]
    return {"format": "hw6-ridge-v1", "coefficients": [gain, *solve(matrix, target)]}


def estimate(artifact, features):
    return math.fsum(coefficient * value for coefficient, value in zip(artifact["coefficients"], design(features)))


def train(input_dir, model_out, work_dir):
    calendar = read(input_dir / "request.json")
    slices = read(input_dir / "slices.json")["slices"]
    zones = {zone: name for name, members in slices.items() for zone in members}
    observed = parse_date(calendar["observed_from"])
    start = max(observed, parse_date(calendar["train_from"]))
    end = min(SCORE_START, parse_date(calendar["observed_until"]))
    source = input_dir / "train/events.jsonl"
    if not source.is_file():
        source = source.with_suffix(".jsonl.gz")
    totals = weekly_history(source, zones, observed, end)
    if not totals:
        raise ValueError("The training corpus contains no observed days")
    selection = calendar.get("training_selection", {})
    end = min(end, parse_date(selection.get("until", end.isoformat())))
    exclusions = {(name, parse_date(week)) for name, week in selection.get("excluded_pairs", [])}
    candidates = list(weeks(start, end))
    if not candidates:
        raise ValueError("No complete training weeks")
    covered = {week for _, week in totals}
    # A missing corpus week is a collection gap, so do not fit its zero
    # targets or treat a rolling mean across the gap as measured demand.
    annual = [
        day for day in candidates
        if all(day - lag * WEEK in covered for lag in (0, 1, 2, 3, 4, 52))
    ]
    online_pairs = {(name, parse_date(day)) for name, day in selection.get("online_pairs", [])}
    online = {day for _, day in online_pairs}
    training_weeks = [
        day for day in candidates if day in annual or day in online or (not annual and day in covered)
    ]
    rows = []
    for day in training_weeks:
        for name in slices:
            pair = (name, day)
            if pair not in exclusions and (day not in online or pair in totals or pair in online_pairs):
                features = vector(day, lambda week: totals.get((name, week), 0))
                rows.append((features, totals.get(pair, 0)))
    if not rows:
        raise ValueError("No eligible training targets")
    fitted = fit(rows)
    mae = statistics.fmean(abs(max(0.0, estimate(fitted, features)) - fact) for features, fact in rows)
    versions = model_out / MODEL_NAME
    existing = [int(path.name) for path in versions.glob("*") if path.is_dir() and path.name.isdecimal()]
    version = str(max(existing, default=0) + 1)
    try:
        work_dir.mkdir()
    except FileExistsError:
        created_work_dir = False
    else:
        created_work_dir = True
    if work_dir.is_symlink():
        raise ValueError("Training requires a real staging directory")
    if any(work_dir.iterdir()):
        raise ValueError("Training requires an empty staging directory")
    # For new staging, inherit the existing workspace owner rather than
    # the trainer UID. Never change ownership of caller-created staging.
    staging_owner = (work_dir.parent if created_work_dir else work_dir).stat()
    folder = work_dir / MODEL_NAME / version
    folder.mkdir(parents=True)
    (folder / "ridge.json").write_text(dump(fitted) + "\n")
    (folder / "schema.json").write_text(dump({"feature_order": list(FEATURES)}) + "\n")
    manifest = {
        "model_name": MODEL_NAME, "model_version": version,
        "files": {
            name: {**info, "size": info["bytes"]}
            for name in ("ridge.json", "schema.json")
            for info in (file_info(folder / name),)
        },
        "training": {
            "window_from": training_weeks[0].isoformat(),
            "window_until": (training_weeks[-1] + WEEK).isoformat(),
            "mae_train": mae,
        },
    }
    (folder / "manifest.json").write_text(dump(manifest) + "\n")
    # A separate publisher may run under the workspace owner's UID.
    directories = [folder, folder.parent]
    if created_work_dir or staging_owner.st_uid == 0:
        directories.append(work_dir)
    handoff(staging_owner, folder, directories)
    return folder


def handoff(owner, folder, directories):
    if os.geteuid() != 0:
        return
    if owner.st_uid:
        for path in (*folder.iterdir(), *directories):
            os.chown(path, owner.st_uid, owner.st_gid, follow_symlinks=False)
    else:
        # Shared course volume: the next process's UID is not known.
        for path in folder.iterdir():
            path.chmod(0o644)
        for path in directories:
            path.chmod(0o777)


def register_run(manifest, trigger):
    endpoint = os.environ.get("MLFLOW_TRACKING_URI", "http://mlflow:5000").rstrip("/") + "/api/2.0/mlflow"
    from urllib.error import HTTPError

    try:
        experiment = http_json(endpoint + "/experiments/get-by-name?experiment_name=hw6")["experiment"]
        experiment_id = experiment["experiment_id"]
    except HTTPError as exc:
        if exc.code != 404:
            raise
        experiment_id = http_json(endpoint + "/experiments/create", data={"name": "hw6"})["experiment_id"]
    tags = {
        "model_name": manifest["model_name"], "model_version": manifest["model_version"],
        **manifest["training"], "trigger": trigger,
    }
    run = http_json(endpoint + "/runs/create", data={
        "experiment_id": experiment_id, "start_time": time.time_ns() // 1_000_000,
        "tags": [{"key": f"hw6.{key}", "value": str(value)} for key, value in tags.items()],
    })["run"]["info"]["run_id"]
    http_json(endpoint + "/runs/update", data={
        "run_id": run, "status": "FINISHED", "end_time": time.time_ns() // 1_000_000,
    })
    return run


def publish_bundle(work_dir, model_out, trigger=None):
    """Only registered runs must finish in MLflow before the atomic rename."""
    parents = list(work_dir.iterdir())
    if len(parents) != 1 or not parents[0].is_dir():
        raise ValueError("Expected one model directory in staging")
    versions = list(parents[0].iterdir())
    if len(versions) != 1 or not versions[0].is_dir():
        raise ValueError("Expected one version directory in staging")
    folder = versions[0]
    manifest, _, _, _ = verify_bundle(folder)
    model_out.mkdir(parents=True, exist_ok=True)
    out_owner = model_out.stat()
    destination = model_out / folder.parent.name / folder.name
    created_parent = not destination.parent.exists()
    destination.parent.mkdir(parents=True, exist_ok=True)
    if destination.exists():
        raise FileExistsError(destination)
    run_id = register_run(manifest, trigger) if trigger is not None else None
    folder.rename(destination)
    if trigger is None:
        directories = [destination]
        if created_parent:
            directories.append(destination.parent)
        handoff(out_owner, destination, directories)
        with suppress(OSError):
            folder.parent.rmdir()
        verify_bundle(destination)
    return destination, manifest, run_id


def publish(work_dir, model_out, trigger):
    _, manifest, run_id = publish_bundle(work_dir, model_out, trigger)
    return {
        "model_name": manifest["model_name"], "candidate_version": manifest["model_version"],
        "run_id": run_id,
    }


def main():
    source = Path(os.environ.get("HW6_INPUT_DIR", "/input"))
    models = Path(os.environ.get("HW6_MODEL_OUT", "/models"))
    mode = sys.argv[1:] or ["stage"]
    if mode not in (["stage"], ["publish-initial"]):
        raise SystemExit("usage: python -m forecast6.train [stage|publish-initial]")
    work_env = os.environ.get("HW6_WORK_DIR") if mode == ["stage"] else None
    if not work_env:
        models.mkdir(parents=True, exist_ok=True)
    staging = nullcontext(work_env) if work_env else tempfile.TemporaryDirectory(prefix=".staging-", dir=models)
    with staging as path:
        work = Path(path)
        created = not work.exists()
        folder = train(source, models, work)
        if mode == ["publish-initial"]:
            print(dump(publish(work, models, "probe")))
        elif work_env and os.environ.get("HW6_STAGE_ONLY") == "1":
            print(f"Staged model bundle: {folder.relative_to(work)}", flush=True)
        else:
            published, _, _ = publish_bundle(work, models)
            if created:
                with suppress(OSError):
                    work.rmdir()
            print(f"Published model bundle: {published.relative_to(models)}", flush=True)


if __name__ == "__main__":
    main()
