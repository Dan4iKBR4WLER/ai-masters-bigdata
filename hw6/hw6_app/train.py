from __future__ import annotations

import errno
import gzip
import json
import math
import os
import shutil
import statistics
import sys
from collections import defaultdict
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import numpy as np

from hw6_app.common import (
    COURSE_FEATURE_ORDER,
    compute_course_features,
    load_request_config,
    load_slices,
    sha256_file,
    utc_now_iso,
    week_monday,
)

MODEL_NAME = "demand-ridge"
SELECT_IDX = [0, 4, 5, 6, 7, 8, 9]
SCORE_START = date(2017, 1, 2)
WEEK = timedelta(days=7)
DEFAULT_LEVEL_PENALTY = 0.24
DEFAULT_REFERENCE_ENERGY = 0.45
DEFAULT_CONTRAST_PENALTIES = (0.0008, 0.001, 0.02, 0.02, 0.02)


def _design(features: list[float] | np.ndarray) -> tuple[float, float, float, float, float, float]:
    lag1 = float(features[0])
    lag52 = float(features[4])
    ma4 = float(features[5])
    sine = float(features[8])
    cosine = float(features[9])
    trend = float(features[10])
    seasonal_level = lag52 if lag52 != 0.0 else ma4
    level = (0.35 * lag1 + 0.25 * ma4 + 0.40 * seasonal_level) / 100_000.0
    return (
        level,
        (lag1 - ma4) / 100_000.0,
        (seasonal_level - ma4) / 100_000.0,
        level * (trend - 1.5),
        level * sine,
        level * cosine,
    )


class DemandRidgeForecaster:
    """Two-stage pooled-level Ridge model (hw6-ridge-v1) with legacy v2 load support."""

    def __init__(
        self,
        level_penalty: float = DEFAULT_LEVEL_PENALTY,
        reference_energy: float = DEFAULT_REFERENCE_ENERGY,
        contrast_penalties: tuple[float, ...] = DEFAULT_CONTRAST_PENALTIES,
    ) -> None:
        self.kind_: str = "hw6_ridge_v1"
        self.level_penalty = float(level_penalty)
        self.reference_energy = float(reference_energy)
        self.contrast_penalties = tuple(float(p) for p in contrast_penalties)
        self.coefficients_: list[float] = [0.0] * 6
        self.select_idx_: list[int] = list(SELECT_IDX)
        self.w_main_: np.ndarray | None = None
        self.b_main_: float = 0.0
        self.y_scale_factor_: float = 1.0

    def fit(self, X: np.ndarray, y: np.ndarray) -> "DemandRidgeForecaster":
        X = np.asarray(X, dtype=np.float64)
        y = np.asarray(y, dtype=np.float64)
        if len(X) == 0:
            raise ValueError("No eligible training targets")

        levels, *contrasts = zip(*(_design(row) for row in X))
        facts = [float(val) for val in y]

        cross_product = statistics.fmean(lvl * fact for lvl, fact in zip(levels, facts))
        energy = statistics.fmean(lvl * lvl for lvl in levels)
        gain = (
            cross_product
            / (energy + self.level_penalty)
            * (1.0 + self.level_penalty / self.reference_energy)
        )

        residuals = [fact - gain * lvl for fact, lvl in zip(facts, levels)]
        mat = np.asarray(
            [
                [
                    statistics.fmean(a * b for a, b in zip(left, right))
                    + (self.contrast_penalties[i] if i == j else 0.0)
                    for j, right in enumerate(contrasts)
                ]
                for i, left in enumerate(contrasts)
            ],
            dtype=np.float64,
        )
        rhs = np.asarray(
            [statistics.fmean(a * b for a, b in zip(col, residuals)) for col in contrasts],
            dtype=np.float64,
        )
        rest = np.linalg.solve(mat, rhs).tolist()
        self.kind_ = "hw6_ridge_v1"
        self.coefficients_ = [float(gain), *[float(c) for c in rest]]
        return self

    def predict(self, X: np.ndarray) -> np.ndarray:
        X = np.asarray(X, dtype=np.float64)
        if self.kind_ == "hw6_ridge_v1":
            preds = [
                max(0.0, math.fsum(c * v for c, v in zip(self.coefficients_, _design(row))))
                for row in X
            ]
            return np.asarray(preds, dtype=np.float64)
        Xs = X[:, self.select_idx_]
        pred = (Xs @ self.w_main_ + self.b_main_) * self.y_scale_factor_
        return np.maximum(0.0, pred)

    def to_dict(self) -> dict[str, Any]:
        return {
            "type": "hw6_ridge_v1",
            "coefficients": [float(c) for c in self.coefficients_],
            "level_penalty": self.level_penalty,
            "reference_energy": self.reference_energy,
            "contrast_penalties": list(self.contrast_penalties),
        }

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "DemandRidgeForecaster":
        if d.get("type") == "hw6_ridge_v1" or "coefficients" in d:
            obj = cls(
                level_penalty=d.get("level_penalty", DEFAULT_LEVEL_PENALTY),
                reference_energy=d.get("reference_energy", DEFAULT_REFERENCE_ENERGY),
                contrast_penalties=tuple(d.get("contrast_penalties", DEFAULT_CONTRAST_PENALTIES)),
            )
            obj.kind_ = "hw6_ridge_v1"
            obj.coefficients_ = [float(c) for c in d["coefficients"]]
            return obj
        obj = cls()
        obj.kind_ = "demand_ridge_v2"
        obj.select_idx_ = list(d.get("select_idx", SELECT_IDX))
        obj.w_main_ = np.asarray(d["w_main"], dtype=np.float64)
        obj.b_main_ = float(d["b_main"])
        obj.y_scale_factor_ = float(d.get("y_scale_factor", 1.0))
        return obj


def _iter_events(events_path: Path):
    if events_path.suffix == ".gz":
        opener = lambda p: gzip.open(p, "rt", encoding="utf-8")
    else:
        opener = lambda p: p.open("r", encoding="utf-8")
    with opener(events_path) as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            yield json.loads(line)


def _next_version(model_out: Path, model_name: str) -> str:
    mdir = model_out / model_name
    if not mdir.is_dir():
        return "1"
    nums = [int(child.name) for child in mdir.iterdir() if child.is_dir() and child.name.isdigit()]
    return str(max(nums) + 1) if nums else "1"


def _candidate_weeks(start: date, end: date) -> list[date]:
    rem = (7 - start.weekday()) % 7
    cur = start + timedelta(days=rem)
    out: list[date] = []
    while cur + WEEK <= end:
        out.append(cur)
        cur += WEEK
    return out


def _load_training_rows(
    events_path: Path,
    slices_order: list[str],
    zone_to_slice: dict[int, str],
    observed_from: date,
    train_from: date,
    observed_until: date | None = None,
    training_selection: dict[str, Any] | None = None,
) -> tuple[np.ndarray, np.ndarray, str, str]:
    start = max(observed_from, train_from)
    end = min(SCORE_START, observed_until) if observed_until is not None else SCORE_START

    daily: dict[tuple[int, date], int] = {}
    for ev in _iter_events(events_path):
        z = ev.get("zone_id")
        ds = ev.get("date")
        tc = ev.get("trip_count")
        if not isinstance(z, int) or isinstance(z, bool) or z not in zone_to_slice:
            continue
        if not isinstance(tc, int) or isinstance(tc, bool) or tc < 0:
            continue
        if not isinstance(ds, str):
            continue
        d = date.fromisoformat(ds)
        if not (observed_from <= d < end):
            continue
        key = (z, d)
        if key not in daily:
            daily[key] = tc

    slice_weekly: dict[str, dict[date, int]] = {s: defaultdict(int) for s in slices_order}
    covered: set[date] = set()
    for (z, d), tc in daily.items():
        w = week_monday(d)
        slice_weekly[zone_to_slice[z]][w] += tc
        covered.add(w)

    if not covered:
        raise ValueError("The training corpus contains no observed days")

    selection = training_selection or {}
    if selection.get("until"):
        end = min(end, date.fromisoformat(selection["until"]))
    exclusions = {(name, date.fromisoformat(wk)) for name, wk in selection.get("excluded_pairs", [])}
    online_pairs = {(name, date.fromisoformat(wk)) for name, wk in selection.get("online_pairs", [])}
    online_weeks = {wk for _, wk in online_pairs}

    candidates = _candidate_weeks(start, end)
    if not candidates:
        candidates = sorted(w for w in covered if w >= week_monday(start)) or sorted(covered)

    annual = [
        day for day in candidates
        if all(day - lag * WEEK in covered for lag in (0, 1, 2, 3, 4, 52))
    ]
    training_weeks = [
        day for day in candidates
        if day in annual or day in online_weeks or (not annual and day in covered)
    ]
    if not training_weeks:
        training_weeks = sorted(covered)

    X_rows: list[list[float]] = []
    y_rows: list[float] = []
    for w in training_weeks:
        for s in slices_order:
            pair = (s, w)
            if pair in exclusions:
                continue
            if w in online_weeks and w not in slice_weekly[s] and pair not in online_pairs:
                continue
            X_rows.append(compute_course_features(slice_weekly[s], w, observed_from))
            y_rows.append(float(slice_weekly[s].get(w, 0)))

    if not X_rows:
        raise ValueError("No eligible training targets")

    win_from = training_weeks[0].isoformat()
    win_until = (training_weeks[-1] + WEEK).isoformat()
    return np.asarray(X_rows, dtype=np.float64), np.asarray(y_rows, dtype=np.float64), win_from, win_until


def _handoff(owner_stat: os.stat_result, folder: Path, directories: list[Path]) -> None:
    if os.geteuid() != 0:
        return
    if owner_stat.st_uid:
        for path in (*folder.iterdir(), *directories):
            os.chown(path, owner_stat.st_uid, owner_stat.st_gid, follow_symlinks=False)
    else:
        for path in folder.iterdir():
            path.chmod(0o644)
        for path in directories:
            path.chmod(0o777)


def train_and_stage(
    input_dir: Path,
    model_out: Path,
    work_dir: Path,
    trigger: str = "manual",
    publish_directly: bool = False,
    log_mlflow: bool = True,
) -> dict[str, Any]:
    req = load_request_config(input_dir)
    observed_from = date.fromisoformat(req["observed_from"])
    train_from = date.fromisoformat(req.get("train_from", req["observed_from"]))
    raw_until = req.get("observed_until")
    observed_until = date.fromisoformat(raw_until) if raw_until else None
    training_selection = req.get("training_selection")
    slices_order, _, zone_to_slice = load_slices(input_dir)

    events_path = input_dir / "train" / "events.jsonl"
    if not events_path.is_file():
        gz_path = input_dir / "train" / "events.jsonl.gz"
        if gz_path.is_file():
            events_path = gz_path
        else:
            raise FileNotFoundError(f"Training corpus not found in {input_dir}/train/")

    X, y, win_from, win_until = _load_training_rows(
        events_path,
        slices_order,
        zone_to_slice,
        observed_from,
        train_from,
        observed_until=observed_until,
        training_selection=training_selection,
    )
    model = DemandRidgeForecaster()
    model.fit(X, y)
    preds = model.predict(X)
    mae_train = float(np.mean(np.abs(preds - y)))

    created_work_dir = not work_dir.exists()
    work_dir.mkdir(parents=True, exist_ok=True)
    owner_stat = (work_dir.parent if created_work_dir else work_dir).stat()

    version = _next_version(model_out, MODEL_NAME)
    stage_dir = work_dir / MODEL_NAME / version
    stage_dir.mkdir(parents=True, exist_ok=True)

    artifact_path = stage_dir / "model.json"
    artifact_path.write_text(json.dumps(model.to_dict(), indent=2) + "\n", encoding="utf-8")

    schema_path = stage_dir / "schema.json"
    schema_obj = {"feature_order": COURSE_FEATURE_ORDER}
    schema_path.write_text(json.dumps(schema_obj, indent=2) + "\n", encoding="utf-8")

    files_meta = {
        "model.json": {
            "sha256": sha256_file(artifact_path),
            "bytes": artifact_path.stat().st_size,
        },
        "schema.json": {
            "sha256": sha256_file(schema_path),
            "bytes": schema_path.stat().st_size,
        },
    }

    run_id = None
    if log_mlflow and os.environ.get("MLFLOW_TRACKING_URI"):
        try:
            os.environ.setdefault("GIT_PYTHON_REFRESH", "quiet")
            os.environ.setdefault("MLFLOW_HTTP_REQUEST_TIMEOUT", "3")
            os.environ.setdefault("MLFLOW_HTTP_REQUEST_MAX_RETRIES", "1")
            import mlflow

            mlflow.set_tracking_uri(os.environ["MLFLOW_TRACKING_URI"])
            mlflow.set_experiment("hw6")
            with mlflow.start_run(run_name=f"{MODEL_NAME}-v{version}") as run:
                run_id = run.info.run_id
                mlflow.set_tags(
                    {
                        "hw6.model_name": MODEL_NAME,
                        "hw6.model_version": version,
                        "hw6.window_from": win_from,
                        "hw6.window_until": win_until,
                        "hw6.mae_train": f"{mae_train:.6f}",
                        "hw6.trigger": trigger,
                    }
                )
                mlflow.log_metric("mae_train", mae_train)
                mlflow.log_param("rows", int(len(y)))
        except Exception as exc:
            print(f"WARN: mlflow logging skipped: {exc}", file=sys.stderr)

    manifest_obj = {
        "model_name": MODEL_NAME,
        "model_version": version,
        "window_from": win_from,
        "window_until": win_until,
        "mae_train": mae_train,
        "run_id": run_id,
        "created_at": utc_now_iso(),
        "files": files_meta,
    }
    manifest_path = stage_dir / "manifest.json"
    manifest_path.write_text(json.dumps(manifest_obj, indent=2) + "\n", encoding="utf-8")

    handoff_dirs = [stage_dir, stage_dir.parent]
    if created_work_dir or owner_stat.st_uid == 0:
        handoff_dirs.append(work_dir)
    _handoff(owner_stat, stage_dir, handoff_dirs)

    if publish_directly:
        dest_parent = model_out / MODEL_NAME
        dest_parent.mkdir(parents=True, exist_ok=True)
        dest_dir = dest_parent / version
        if dest_dir.exists():
            raise FileExistsError(f"Version collision: {dest_dir} already exists")
        try:
            os.replace(stage_dir, dest_dir)
        except OSError as exc:
            if exc.errno == errno.EXDEV:
                shutil.move(str(stage_dir), str(dest_dir))
            else:
                raise
        try:
            stage_parent = work_dir / MODEL_NAME
            if stage_parent.is_dir() and not any(stage_parent.iterdir()):
                stage_parent.rmdir()
        except OSError:
            pass

    return manifest_obj


def _resolve_models_path(raw: str | None, default: str) -> Path:
    val = (raw or "").strip() or default
    p = Path(val)
    if not p.is_absolute() and (val == "models" or val.startswith("models/")) and Path("/models").is_dir():
        rel = val[len("models"):].lstrip("/")
        return Path("/models") / rel if rel else Path("/models")
    return p


def main() -> int:
    input_dir = Path((os.environ.get("HW6_INPUT_DIR") or "").strip() or "/input")
    model_out = _resolve_models_path(os.environ.get("HW6_MODEL_OUT"), "/models")
    work_dir_env = (os.environ.get("HW6_WORK_DIR") or "").strip()
    trigger = (os.environ.get("HW6_TRAIN_TRIGGER") or "").strip() or "manual"
    skip_publish = os.environ.get("HW6_SKIP_PUBLISH", "0") == "1"
    if work_dir_env:
        work_dir = _resolve_models_path(work_dir_env, str(model_out / f".work_{os.getpid()}"))
    else:
        work_dir = model_out / f".work_{os.getpid()}"
    publish = not skip_publish
    res = train_and_stage(
        input_dir=input_dir,
        model_out=model_out,
        work_dir=work_dir,
        trigger=trigger,
        publish_directly=publish,
        log_mlflow=True,
    )
    print(json.dumps(res, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
