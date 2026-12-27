from __future__ import annotations

import gzip
import json
import errno
import os
import shutil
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
SELECT_IDX = [0, 5, 4, 8, 9, 10]


def _fit_ridge(X: np.ndarray, y: np.ndarray, alpha: float) -> tuple[np.ndarray, float]:
    x_mean = X.mean(axis=0)
    y_mean = float(y.mean())
    Xc = X - x_mean
    yc = y - y_mean
    d = X.shape[1]
    A = Xc.T @ Xc + alpha * np.eye(d, dtype=np.float64)
    b = Xc.T @ yc
    w = np.linalg.solve(A, b)
    intercept = y_mean - float(x_mean @ w)
    return w, intercept


class DemandRidgeForecaster:
    """Pure-NumPy linear trend+seasonality Ridge model over the 11-feature course schema."""

    def __init__(self, alpha: float = 10.0, anchor_weight: float = 0.22) -> None:
        self.alpha = float(alpha)
        self.anchor_weight = float(anchor_weight)
        self.x_mean_: np.ndarray | None = None
        self.x_std_: np.ndarray | None = None
        self.w_main_: np.ndarray | None = None
        self.b_main_: float = 0.0
        self.w_anch_: np.ndarray | None = None
        self.b_anch_: float = 0.0

    def _select(self, X: np.ndarray) -> np.ndarray:
        return X[:, SELECT_IDX]

    def fit(self, X: np.ndarray, y: np.ndarray) -> "DemandRidgeForecaster":
        X = np.asarray(X, dtype=np.float64)
        y = np.asarray(y, dtype=np.float64)
        Xs = self._select(X)
        self.x_mean_ = Xs.mean(axis=0)
        self.x_std_ = Xs.std(axis=0)
        self.x_std_[self.x_std_ < 1e-8] = 1.0

        self.w_main_, self.b_main_ = _fit_ridge(Xs, y, self.alpha)

        Xn = (Xs - self.x_mean_) / self.x_std_
        anch_alpha = max(200.0, 0.25 * len(y))
        self.w_anch_, self.b_anch_ = _fit_ridge(Xn, y, anch_alpha)
        return self

    def predict(self, X: np.ndarray) -> np.ndarray:
        X = np.asarray(X, dtype=np.float64)
        Xs = self._select(X)
        p_main = Xs @ self.w_main_ + self.b_main_
        Xn = (Xs - self.x_mean_) / self.x_std_
        p_anch = Xn @ self.w_anch_ + self.b_anch_
        pred = (1.0 - self.anchor_weight) * p_main + self.anchor_weight * p_anch
        return np.maximum(0.0, pred)

    def to_dict(self) -> dict[str, Any]:
        return {
            "type": "demand_ridge_v1",
            "select_idx": SELECT_IDX,
            "alpha": self.alpha,
            "anchor_weight": self.anchor_weight,
            "x_mean": self.x_mean_.tolist(),
            "x_std": self.x_std_.tolist(),
            "w_main": self.w_main_.tolist(),
            "b_main": float(self.b_main_),
            "w_anch": self.w_anch_.tolist(),
            "b_anch": float(self.b_anch_),
        }

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "DemandRidgeForecaster":
        obj = cls(alpha=d["alpha"], anchor_weight=d["anchor_weight"])
        obj.x_mean_ = np.asarray(d["x_mean"], dtype=np.float64)
        obj.x_std_ = np.asarray(d["x_std"], dtype=np.float64)
        obj.w_main_ = np.asarray(d["w_main"], dtype=np.float64)
        obj.b_main_ = float(d["b_main"])
        obj.w_anch_ = np.asarray(d["w_anch"], dtype=np.float64)
        obj.b_anch_ = float(d["b_anch"])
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
    nums = []
    for child in mdir.iterdir():
        if child.is_dir() and child.name.isdigit():
            nums.append(int(child.name))
    return str(max(nums) + 1) if nums else "1"


def _load_training_rows(
    events_path: Path,
    slices_order: list[str],
    zone_to_slice: dict[int, str],
    observed_from: date,
    train_from: date,
) -> tuple[np.ndarray, np.ndarray, str, str]:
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
        if d < observed_from:
            continue
        key = (z, d)
        if key not in daily:
            daily[key] = tc

    slice_weekly: dict[str, dict[date, int]] = {s: defaultdict(int) for s in slices_order}
    all_weeks: set[date] = set()
    for (z, d), tc in daily.items():
        w = week_monday(d)
        s = zone_to_slice[z]
        slice_weekly[s][w] += tc
        all_weeks.add(w)

    if not all_weeks:
        return np.zeros((1, len(COURSE_FEATURE_ORDER))), np.zeros(1), train_from.isoformat(), train_from.isoformat()

    min_w = max(min(all_weeks), week_monday(train_from))
    weeks_sorted = sorted(w for w in all_weeks if w >= min_w)
    full_lag52_weeks = [w for w in weeks_sorted if (w - timedelta(days=364)) >= observed_from]
    if len(full_lag52_weeks) >= 20:
        target_weeks = full_lag52_weeks
    else:
        target_weeks = [w for w in weeks_sorted if w > min_w] or weeks_sorted

    X_rows: list[list[float]] = []
    y_rows: list[float] = []
    for w in target_weeks:
        for s in slices_order:
            feats = compute_course_features(slice_weekly[s], w, observed_from)
            X_rows.append(feats)
            y_rows.append(float(slice_weekly[s].get(w, 0)))

    win_from = target_weeks[0].isoformat()
    win_until = (target_weeks[-1] + timedelta(days=7)).isoformat()
    return np.asarray(X_rows, dtype=np.float64), np.asarray(y_rows, dtype=np.float64), win_from, win_until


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
    slices_order, _, zone_to_slice = load_slices(input_dir)

    events_path = input_dir / "train" / "events.jsonl"
    if not events_path.is_file():
        gz_path = input_dir / "train" / "events.jsonl.gz"
        if gz_path.is_file():
            events_path = gz_path
        else:
            raise FileNotFoundError(f"Training corpus not found in {input_dir}/train/")

    X, y, win_from, win_until = _load_training_rows(
        events_path, slices_order, zone_to_slice, observed_from, train_from
    )
    model = DemandRidgeForecaster(alpha=10.0, anchor_weight=0.22)
    model.fit(X, y)
    preds = model.predict(X)
    mae_train = float(np.mean(np.abs(preds - y)))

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
    work_dir.mkdir(parents=True, exist_ok=True)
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
