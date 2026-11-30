from __future__ import annotations

import json
import os
import sys
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DecimalType,
    LongType,
    StringType,
    StructField,
    StructType,
)

sys.path.insert(0, str(Path(__file__).resolve().parent))
from common import (
    CONTRACT_VERSION,
    S3_ACCESS_KEY,
    S3_ENDPOINT,
    S3_SECRET_KEY,
    StageError,
    delete_s3_prefix,
    ensure_bucket,
    get_s3_client,
    pretty_json_bytes,
    put_s3_bytes,
    record_stage_error,
)

OUTPUT_SCHEMA = StructType(
    [
        StructField("customer_id", StringType(), False),
        StructField("as_of", StringType(), False),
        StructField("order_count", LongType(), False),
        StructField("total_amount", DecimalType(20, 6), False),
        StructField("average_order_amount", DecimalType(20, 2), False),
        StructField("label", LongType(), False),
        StructField("split", StringType(), False),
    ]
)

ALIASES = {
    "invoice_id": ("invoice_id", "Invoice", "invoice"),
    "customer_id": ("customer_id", "Customer ID", "customer"),
    "invoice_at": ("invoice_at", "InvoiceDate", "invoice_date"),
    "quantity": ("quantity", "Quantity"),
    "unit_price": ("unit_price", "Price", "price"),
}


def _parse_dt(val: str) -> datetime:
    try:
        dt = datetime.strptime(val, "%Y-%m-%dT%H:%M:%S")
    except ValueError as exc:
        raise StageError("INVALID_REQUEST", f"Invalid ISO timestamp: {val}") from exc
    if dt.strftime("%Y-%m-%dT%H:%M:%S") != val:
        raise StageError("INVALID_REQUEST", f"Non-canonical timestamp: {val}")
    return dt


def _configure_s3(spark: SparkSession) -> None:
    hconf = spark.sparkContext._jsc.hadoopConfiguration()
    hconf.set("fs.s3a.endpoint", S3_ENDPOINT)
    hconf.set("fs.s3a.access.key", S3_ACCESS_KEY)
    hconf.set("fs.s3a.secret.key", S3_SECRET_KEY)
    hconf.set("fs.s3a.path.style.access", "true")
    hconf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    hconf.set("fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
    hconf.set("fs.s3a.connection.ssl.enabled", "false")


def main() -> None:
    execution_id = os.environ.get("HW3_EXECUTION_ID", "").strip()
    if not execution_id:
        raise RuntimeError("HW3_EXECUTION_ID is required")

    s3 = get_s3_client()
    ensure_bucket(s3)
    spark = None

    try:
        req_obj = s3.get_object(Bucket="hw3", Key=f"runs/{execution_id}/input/request.json")
        request = json.loads(req_obj["Body"].read().decode("utf-8"))

        observed_from = _parse_dt(request["observed_from"])
        observed_until = _parse_dt(request["observed_until"])
        history_days = int(request["history_days"])
        horizon_days = int(request["horizon_days"])
        snapshots = request["snapshots"]

        if {s["split"] for s in snapshots} != {"train", "validation", "test"}:
            raise StageError("INVALID_REQUEST", "Full DAG requires train, validation, and test snapshots")

        by_split = {s["split"]: _parse_dt(s["as_of"]) for s in snapshots}
        if not (by_split["train"] < by_split["validation"] < by_split["test"]):
            raise StageError("INVALID_REQUEST", "Snapshots must satisfy train < validation < test")
        if by_split["train"] + timedelta(days=horizon_days) > by_split["validation"]:
            raise StageError("INVALID_REQUEST", "Train label horizon not mature before validation")
        if by_split["validation"] + timedelta(days=horizon_days) > by_split["test"]:
            raise StageError("INVALID_REQUEST", "Validation label horizon not mature before test")

        parsed_snapshots: list[tuple[str, str, datetime, datetime]] = []
        for snap in snapshots:
            split = snap["split"]
            as_of_str = snap["as_of"]
            as_of_dt = _parse_dt(as_of_str)
            start_dt = as_of_dt - timedelta(days=history_days)
            end_dt = as_of_dt + timedelta(days=horizon_days)
            if start_dt < observed_from or end_dt > observed_until:
                raise StageError(
                    "INCOMPLETE_OBSERVATION",
                    f"Window [{start_dt}, {end_dt}) outside [{observed_from}, {observed_until})",
                )
            parsed_snapshots.append((split, as_of_str, start_dt, end_dt))

        spark = (
            SparkSession.builder.appName("online_retail_training")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("WARN")
        _configure_s3(spark)

        raw_df = (
            spark.read.option("header", "true")
            .option("multiLine", "true")
            .option("escape", '"')
            .csv(f"s3a://hw3/runs/{execution_id}/input/input.csv.gz")
        )

        col_map: dict[str, str] = {}
        existing = {c.strip(): c for c in raw_df.columns}
        for canonical, opts in ALIASES.items():
            found = next((existing[o] for o in opts if o in existing), None)
            if not found:
                raise StageError("INVALID_REQUEST", f"Missing required CSV column: {canonical}")
            col_map[canonical] = found

        events = (
            raw_df.select(
                F.trim(F.col(col_map["customer_id"])).alias("customer_id"),
                F.trim(F.col(col_map["invoice_id"])).alias("invoice_id"),
                F.to_timestamp(F.trim(F.col(col_map["invoice_at"])), "yyyy-MM-dd'T'HH:mm:ss").alias("invoice_ts"),
                F.trim(F.col(col_map["quantity"])).cast(DecimalType(20, 6)).alias("qty_dec"),
                F.trim(F.col(col_map["unit_price"])).cast(DecimalType(20, 6)).alias("unit_price"),
            )
            .filter(
                F.col("customer_id").isNotNull()
                & (F.col("customer_id") != "")
                & F.col("invoice_id").isNotNull()
                & (~F.upper(F.col("invoice_id")).startswith("C"))
                & F.col("invoice_ts").isNotNull()
                & F.col("qty_dec").isNotNull()
                & (F.col("qty_dec") == F.floor(F.col("qty_dec")))
                & (F.col("qty_dec") > F.lit(0))
                & F.col("unit_price").isNotNull()
                & (F.col("unit_price") > F.lit(0))
            )
            .withColumn("quantity", F.col("qty_dec").cast(LongType()))
            .withColumn("line_amount", (F.col("quantity") * F.col("unit_price")).cast(DecimalType(20, 6)))
            .select("customer_id", "invoice_id", "invoice_ts", "line_amount")
            .cache()
        )

        manifest_splits: dict[str, Any] = {}

        for split, as_of_str, start_dt, end_dt in parsed_snapshots:
            start_lit = F.lit(start_dt.strftime("%Y-%m-%d %H:%M:%S")).cast("timestamp")
            as_of_lit = F.lit(as_of_str.replace("T", " ")).cast("timestamp")
            end_lit = F.lit(end_dt.strftime("%Y-%m-%d %H:%M:%S")).cast("timestamp")

            hist_df = (
                events.filter((F.col("invoice_ts") >= start_lit) & (F.col("invoice_ts") < as_of_lit))
                .groupBy("customer_id")
                .agg(
                    F.countDistinct("invoice_id").cast(LongType()).alias("order_count"),
                    F.sum("line_amount").cast(DecimalType(20, 6)).alias("total_amount"),
                )
            )

            fut_df = (
                events.filter((F.col("invoice_ts") >= as_of_lit) & (F.col("invoice_ts") < end_lit))
                .select("customer_id")
                .distinct()
                .withColumn("has_future", F.lit(1).cast(LongType()))
            )

            split_df = (
                hist_df.join(fut_df, on="customer_id", how="left")
                .select(
                    F.col("customer_id").cast(StringType()).alias("customer_id"),
                    F.lit(as_of_str).cast(StringType()).alias("as_of"),
                    F.col("order_count").cast(LongType()).alias("order_count"),
                    F.col("total_amount").cast(DecimalType(20, 6)).alias("total_amount"),
                    F.bround(F.col("total_amount") / F.col("order_count"), 2)
                    .cast(DecimalType(20, 2))
                    .alias("average_order_amount"),
                    F.coalesce(F.col("has_future"), F.lit(0)).cast(LongType()).alias("label"),
                    F.lit(split).cast(StringType()).alias("split"),
                )
            )

            prefix = f"runs/{execution_id}/examples/{split}/"
            delete_s3_prefix(s3, prefix)

            if split_df.rdd.isEmpty():
                empty_df = spark.createDataFrame([], schema=OUTPUT_SCHEMA)
                empty_df.coalesce(1).write.mode("overwrite").parquet(f"s3a://hw3/{prefix}")
                n_rows, n_pos = 0, 0
            else:
                split_df = split_df.cache()
                split_df.coalesce(1).write.mode("overwrite").parquet(f"s3a://hw3/{prefix}")
                stats = split_df.agg(
                    F.count("*").alias("n"),
                    F.coalesce(F.sum("label"), F.lit(0)).alias("n_pos"),
                ).collect()[0]
                n_rows, n_pos = int(stats["n"]), int(stats["n_pos"])
                split_df.unpersist()

            manifest_splits[split] = {
                "as_of": as_of_str,
                "history_from": start_dt.strftime("%Y-%m-%dT%H:%M:%S"),
                "horizon_until": end_dt.strftime("%Y-%m-%dT%H:%M:%S"),
                "n": n_rows,
                "n_positive": n_pos,
            }

        events.unpersist()

        manifest = {
            "contract_version": CONTRACT_VERSION,
            "execution_id": execution_id,
            "submission_sha": request["submission_sha"],
            "dataset_version": request["dataset_version"],
            "input_sha256": request["input_sha256"],
            "history_days": history_days,
            "horizon_days": horizon_days,
            "splits": manifest_splits,
        }
        put_s3_bytes(
            s3,
            f"runs/{execution_id}/examples/manifest.json",
            pretty_json_bytes(manifest),
            "application/json",
        )
    except StageError as exc:
        record_stage_error(s3, execution_id, "build_examples", exc.error_code, exc.message)
        raise
    except Exception as exc:
        record_stage_error(s3, execution_id, "build_examples", "INVALID_REQUEST", str(exc))
        raise
    finally:
        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    main()
