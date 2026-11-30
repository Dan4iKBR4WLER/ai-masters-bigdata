from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bundle-dir", required=True)
    parser.add_argument("--input-parquet", required=True)
    parser.add_argument("--output-parquet", required=True)
    parser.add_argument("--experiment-id", required=True)
    args = parser.parse_args()

    bundle_dir = Path(args.bundle_dir)
    manifest = json.loads((bundle_dir / "manifest.json").read_text(encoding="utf-8"))
    schema = json.loads((bundle_dir / "schema.json").read_text(encoding="utf-8"))

    for entry in manifest["files"]:
        f_path = bundle_dir / entry["path"]
        if not f_path.is_file() or _sha256_file(f_path) != entry["sha256"]:
            raise RuntimeError(f"INVALID_BUNDLE: hash mismatch for {entry['path']}")

    canonical_files = sorted(manifest["files"], key=lambda x: x["path"])
    expected_model_id = hashlib.sha256(
        json.dumps(canonical_files, ensure_ascii=True, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    if expected_model_id != manifest["model_id"]:
        raise RuntimeError("INVALID_BUNDLE: model_id mismatch")

    if schema.get("schema_version") != "hw3-features-v1" or schema.get("positive_class") != 1:
        raise RuntimeError("INVALID_BUNDLE: invalid schema")

    feature_names = [f["name"] for f in schema["features"]]
    if feature_names != ["order_count", "total_amount", "average_order_amount"]:
        raise RuntimeError("INVALID_BUNDLE: unexpected feature order")

    pipeline = joblib.load(bundle_dir / "pipeline.joblib")
    df = pq.read_table(args.input_parquet).to_pandas()

    pred_schema = pa.schema(
        [
            ("experiment_id", pa.string()),
            ("customer_id", pa.string()),
            ("as_of", pa.string()),
            ("split", pa.string()),
            ("label", pa.int64()),
            ("probability", pa.float64()),
            ("in_slice", pa.bool_()),
        ]
    )

    if len(df) == 0:
        pq.write_table(pa.Table.from_pylist([], schema=pred_schema), args.output_parquet)
        return

    df = df.sort_values(["as_of", "customer_id"], kind="mergesort").reset_index(drop=True)
    X = pd.DataFrame(index=df.index)
    for fname in feature_names:
        if fname == "order_count":
            X[fname] = df[fname].astype("float64")
        else:
            X[fname] = df[fname].apply(lambda v: float(v)).astype("float64")
    X = X[feature_names]

    raw_probs = pipeline.predict_proba(X)
    est = pipeline.steps[-1][1]
    classes = list(est.classes_)
    if 1 in classes:
        probs = np.asarray(raw_probs[:, classes.index(1)], dtype=np.float64)
    else:
        probs = np.zeros(len(X), dtype=np.float64)

    rows = []
    for idx in range(len(df)):
        rows.append(
            {
                "experiment_id": args.experiment_id,
                "customer_id": str(df.loc[idx, "customer_id"]),
                "as_of": str(df.loc[idx, "as_of"]),
                "split": str(df.loc[idx, "split"]),
                "label": int(df.loc[idx, "label"]),
                "probability": float(probs[idx]),
                "in_slice": bool(int(df.loc[idx, "order_count"]) == 1),
            }
        )

    pq.write_table(pa.Table.from_pylist(rows, schema=pred_schema), args.output_parquet)


if __name__ == "__main__":
    main()
