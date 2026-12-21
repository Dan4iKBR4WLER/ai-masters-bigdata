from __future__ import annotations

import math
from typing import Any

import numpy as np
from sklearn.dummy import DummyClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import (
    FunctionTransformer,
    MaxAbsScaler,
    MinMaxScaler,
    RobustScaler,
    StandardScaler,
)
from sklearn.tree import DecisionTreeClassifier

from common import EPSILON

ALLOWED_PREPROCESSORS = {
    "sklearn.preprocessing.StandardScaler": StandardScaler,
    "sklearn.preprocessing.MinMaxScaler": MinMaxScaler,
    "sklearn.preprocessing.MaxAbsScaler": MaxAbsScaler,
    "sklearn.preprocessing.RobustScaler": RobustScaler,
    "sklearn.preprocessing.FunctionTransformer": FunctionTransformer,
}


def build_pipeline(config: dict[str, Any]) -> Pipeline:
    family = config["family"]
    steps: list[tuple[str, Any]] = []

    for step_cfg in config.get("preprocessing", []):
        name = step_cfg["name"]
        cls_name = step_cfg["class"]
        if cls_name not in ALLOWED_PREPROCESSORS:
            raise ValueError(f"Unsupported preprocessor: {cls_name}")
        params = dict(step_cfg.get("params") or {})
        if cls_name == "sklearn.preprocessing.FunctionTransformer":
            func_val = params.get("func")
            if func_val == "numpy.log1p":
                params["func"] = np.log1p
            elif func_val is not None:
                raise ValueError(f"Unsupported FunctionTransformer func: {func_val}")
        cls = ALLOWED_PREPROCESSORS[cls_name]
        if "random_state" in cls().get_params(deep=False):
            params["random_state"] = 2026
        steps.append((name, cls(**params)))

    est_params = dict(config.get("estimator_params") or {})
    if family == "constant":
        estimator = DummyClassifier(strategy="prior", random_state=2026)
    elif family == "logistic":
        est_params["random_state"] = 2026
        estimator = LogisticRegression(**est_params)
    elif family == "tree":
        est_params["random_state"] = 2026
        estimator = DecisionTreeClassifier(**est_params)
    else:
        raise ValueError(f"Unsupported family: {family}")

    steps.append(("estimator", estimator))
    return Pipeline(steps)


def serialize_param_value(val: Any) -> Any:
    if val is None or isinstance(val, (str, bool, int)):
        return val
    if isinstance(val, float):
        if not math.isfinite(val):
            raise ValueError("Non-finite float parameter")
        return val
    if isinstance(val, np.generic):
        return serialize_param_value(val.item())
    if val is np.log1p:
        return "numpy.log1p"
    if isinstance(val, (list, tuple)):
        return [serialize_param_value(x) for x in val]
    if isinstance(val, dict):
        return {str(k): serialize_param_value(v) for k, v in val.items()}
    raise ValueError(f"Unsupported parameter type in resolved_params: {type(val)}")


def extract_resolved_params(pipeline: Pipeline) -> dict[str, Any]:
    items = []
    for name, step in pipeline.steps:
        cls_path = f"{type(step).__module__}.{type(step).__name__}"
        raw_params = step.get_params(deep=False)
        clean_params = {k: serialize_param_value(v) for k, v in raw_params.items()}
        items.append({"name": name, "class": cls_path, "params": clean_params})
    return {"pipeline": items}


def compute_log_loss(labels: list[int], probabilities: list[float]) -> float | None:
    if not labels:
        return None
    total = 0.0
    for y, p in zip(labels, probabilities):
        p_clip = min(max(float(p), EPSILON), 1.0 - EPSILON)
        total -= y * math.log(p_clip) + (1 - y) * math.log(1.0 - p_clip)
    return total / len(labels)


def compute_roc_auc(labels: list[int], probabilities: list[float]) -> float | None:
    n = len(labels)
    pos = sum(labels)
    neg = n - pos
    if pos == 0 or neg == 0:
        return None
    ordered = sorted(zip(probabilities, labels), key=lambda x: x[0])
    rank_sum = 0.0
    idx = 0
    while idx < n:
        end = idx + 1
        while end < n and ordered[end][0] == ordered[idx][0]:
            end += 1
        avg_rank = (idx + 1 + end) / 2.0
        rank_sum += avg_rank * sum(lbl for _, lbl in ordered[idx:end])
        idx = end
    return (rank_sum - pos * (pos + 1) / 2.0) / (pos * neg)


def build_metric_record(
    experiment_id: str,
    role: str,
    split: str,
    group: str,
    labels: list[int],
    probabilities: list[float],
) -> dict[str, Any]:
    n = len(labels)
    n_pos = int(sum(labels))
    if n == 0:
        return {
            "experiment_id": experiment_id,
            "role": role,
            "split": split,
            "group": group,
            "n": 0,
            "n_positive": 0,
            "log_loss": None,
            "roc_auc": None,
            "log_loss_reason": "empty_group",
            "roc_auc_reason": "empty_group",
        }
    ll = compute_log_loss(labels, probabilities)
    auc = compute_roc_auc(labels, probabilities)
    return {
        "experiment_id": experiment_id,
        "role": role,
        "split": split,
        "group": group,
        "n": n,
        "n_positive": n_pos,
        "log_loss": ll,
        "roc_auc": auc,
        "log_loss_reason": None,
        "roc_auc_reason": None if auc is not None else "single_class",
    }
