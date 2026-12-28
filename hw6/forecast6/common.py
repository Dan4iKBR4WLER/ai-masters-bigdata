import json
import math
import os
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
GROUP = "hw6-workers"
STREAMS = {"event": "hw6:events", "request": "hw6:requests"}
FEATURES = (
    "lag_1", "lag_2", "lag_4", "lag_8", "lag_52",
    "ma_4", "ma_8", "ma_52", "week_sin", "week_cos", "trend",
)
WEEK = timedelta(days=7)
WINDOW = timedelta(days=90)
MODEL_NAME = "weekly-ridge"


class APIError(Exception):
    def __init__(self, code, status=400, message=None):
        super().__init__(message or code.replace("_", " "))
        self.code = code
        self.status = status


def dump(value):
    return json.dumps(value, separators=(",", ":"), sort_keys=True, allow_nan=False)


def read(path):
    return json.loads(path.read_text())


def stamp():
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def parse_date(value):
    if not isinstance(value, str):
        raise ValueError("date must be a string")
    result = date.fromisoformat(value)
    if result.isoformat() != value:
        raise ValueError("date must have format YYYY-MM-DD")
    return result


def monday(day):
    return day - timedelta(days=day.weekday())


def weeks(start, end):
    current = monday(start)
    if current < start:
        current += WEEK
    while current + WEEK <= end:
        yield current
        current += WEEK


def shape(value, fields):
    return isinstance(value, dict) and value.keys() == set(fields.split())


def strings(value, fields):
    return shape(value, fields) and all(isinstance(item, str) for item in value.values())


def require(condition, message=None):
    if not condition:
        raise APIError("invalid_request", message=message)


def finite(value):
    try:
        return type(value) in (float, int) and math.isfinite(value)
    except OverflowError:
        return False


def redis_id(value):
    parts = value.split("-")
    if len(parts) != 2 or any(not part.isascii() or not part.isdecimal() for part in parts):
        raise ValueError("invalid Redis stream ID")
    return tuple(map(int, parts))


def vector(day, get_demand):
    lags = [get_demand(day - WEEK * i) for i in range(1, 53)]
    angle = math.tau * (day.isocalendar().week - 1) / 52
    return [
        *(float(lags[i - 1]) for i in (1, 2, 4, 8, 52)),
        *(sum(lags[:i]) / i for i in (4, 8, 52)),
        math.sin(angle), math.cos(angle), (day - date(2015, 1, 5)).days / 364,
    ]


def version_pair(name=None, version=None):
    return {"model_name": name, "model_version": version}


class Config:
    def __init__(self):
        self.input = Path(os.environ.get("HW6_INPUT_DIR", "/input"))
        self.models = Path(os.environ.get("HW6_MODEL_OUT", "/models"))
        self.validation_mount = Path(os.environ.get("HW6_VALIDATION_DIR", "/validation")) / "validation.json"
        self.request = read(self.input / "request.json")
        self.slices = read(self.input / "slices.json")["slices"]
        self.zones = {zone: name for name, zones in self.slices.items() for zone in zones}
        self.policy = {**read(ROOT / "config/policy.json"), **self.request.get("policy", {})}

    @property
    def validation(self):
        return self.validation_mount if self.validation_mount.is_file() else self.input / "validation.json"

    def day(self, name):
        return parse_date(self.request[name])
