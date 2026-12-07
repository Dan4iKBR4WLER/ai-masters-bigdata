from __future__ import annotations

import json
import os
from datetime import datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, LongType, StringType, StructField, StructType

S3_ENDPOINT = os.environ.get("MLFLOW_S3_ENDPOINT_URL", "http://seaweedfs:8333")
S3_ACCESS_KEY = os.environ.get("AWS_ACCESS_KEY_ID", "local-hw4")
S3_SECRET_KEY = os.environ.get("AWS_SECRET_ACCESS_KEY", "local-hw4-only")
BUCKET_NAME = os.environ.get("HW4_BUCKET", "hw4")

FEATURES_SCHEMA = StructType(
    [
        StructField("client_id", StringType(), False),
        StructField("as_of", StringType(), False),
        StructField("order_count_90d", LongType(), False),
        StructField("total_amount_90d", DecimalType(20, 6), False),
        StructField("average_order_amount_90d", DecimalType(20, 2), False),
        StructField("days_since_last_order", LongType(), False),
        StructField("distinct_stock_codes_90d", LongType(), False),
        StructField("return_rate_90d", DecimalType(10, 6), False),
        StructField("order_count_30d", LongType(), False),
        StructField("total_amount_30d", DecimalType(20, 6), False),
    ]
)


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
    spark = (
        SparkSession.builder.appName("hw4_feature_build")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    _configure_s3(spark)

    try:
        raw_req = "\n".join(
            row["value"]
            for row in spark.read.text(f"s3a://{BUCKET_NAME}/input/request.json").collect()
        )
        request = json.loads(raw_req)
        history_days = int(request.get("history_days", 90))
        snapshots = request["snapshots"]
        raw_df = (
            spark.read.option("header", "true")
            .option("multiLine", "true")
            .option("escape", '"')
            .csv(f"s3a://{BUCKET_NAME}/input/history.csv.gz")
        )

        cleaned = (
            raw_df.select(
                F.trim(F.col("customer_id")).alias("client_id"),
                F.trim(F.col("invoice_id")).alias("invoice_id"),
                F.trim(F.col("stock_code")).alias("stock_code"),
                F.to_timestamp(F.trim(F.col("invoice_at")), "yyyy-MM-dd'T'HH:mm:ss").alias("invoice_ts"),
                F.trim(F.col("quantity")).cast(DecimalType(20, 6)).alias("qty_dec"),
                F.trim(F.col("unit_price")).cast(DecimalType(20, 6)).alias("unit_price"),
            )
            .filter(
                F.col("client_id").isNotNull()
                & (F.col("client_id") != "")
                & F.col("invoice_id").isNotNull()
                & (F.col("invoice_id") != "")
                & F.col("invoice_ts").isNotNull()
                & F.col("qty_dec").isNotNull()
                & F.col("unit_price").isNotNull()
            )
            .withColumn(
                "is_cancel",
                F.upper(F.col("invoice_id")).startswith("C")
                & (F.col("qty_dec") != F.lit(0))
                & (F.col("unit_price") != F.lit(0)),
            )
            .withColumn(
                "is_purchase",
                (~F.upper(F.col("invoice_id")).startswith("C"))
                & (F.col("qty_dec") == F.floor(F.col("qty_dec")))
                & (F.col("qty_dec") > F.lit(0))
                & (F.col("unit_price") > F.lit(0)),
            )
            .filter(F.col("is_purchase") | F.col("is_cancel"))
            .withColumn(
                "line_amount",
                F.when(F.col("is_purchase"), (F.col("qty_dec") * F.col("unit_price")).cast(DecimalType(20, 6))).otherwise(
                    F.lit(0).cast(DecimalType(20, 6))
                ),
            )
            .cache()
        )

        frames = []
        for snap in snapshots:
            as_of_str = snap["as_of"]
            as_of_dt = datetime.strptime(as_of_str, "%Y-%m-%dT%H:%M:%S")
            start_90_dt = as_of_dt - timedelta(days=history_days)
            start_30_dt = as_of_dt - timedelta(days=30)

            as_of_lit = F.lit(as_of_dt.strftime("%Y-%m-%d %H:%M:%S")).cast("timestamp")
            s90_lit = F.lit(start_90_dt.strftime("%Y-%m-%d %H:%M:%S")).cast("timestamp")
            s30_lit = F.lit(start_30_dt.strftime("%Y-%m-%d %H:%M:%S")).cast("timestamp")
            as_of_date_lit = F.lit(as_of_dt.strftime("%Y-%m-%d")).cast("date")

            pop_df = (
                cleaned.filter(F.col("invoice_ts") < as_of_lit)
                .select("client_id")
                .distinct()
            )

            last_ord_df = (
                cleaned.filter((F.col("invoice_ts") < as_of_lit) & F.col("is_purchase"))
                .groupBy("client_id")
                .agg(F.max(F.to_date("invoice_ts")).alias("last_order_date"))
            )

            w90_df = (
                cleaned.filter((F.col("invoice_ts") >= s90_lit) & (F.col("invoice_ts") < as_of_lit))
                .groupBy("client_id")
                .agg(
                    F.countDistinct(F.when(F.col("is_purchase"), F.col("invoice_id"))).cast(LongType()).alias("order_count_90d"),
                    F.coalesce(F.sum(F.when(F.col("is_purchase"), F.col("line_amount"))), F.lit(0))
                    .cast(DecimalType(20, 6))
                    .alias("total_amount_90d"),
                    F.countDistinct(F.when(F.col("is_purchase"), F.col("stock_code"))).cast(LongType()).alias("distinct_stock_codes_90d"),
                    F.countDistinct(F.when(F.col("is_cancel"), F.col("invoice_id"))).cast(LongType()).alias("cancel_count_90d"),
                )
            )

            w30_df = (
                cleaned.filter((F.col("invoice_ts") >= s30_lit) & (F.col("invoice_ts") < as_of_lit) & F.col("is_purchase"))
                .groupBy("client_id")
                .agg(
                    F.countDistinct("invoice_id").cast(LongType()).alias("order_count_30d"),
                    F.coalesce(F.sum("line_amount"), F.lit(0)).cast(DecimalType(20, 6)).alias("total_amount_30d"),
                )
            )

            snap_df = (
                pop_df.join(w90_df, on="client_id", how="left")
                .join(w30_df, on="client_id", how="left")
                .join(last_ord_df, on="client_id", how="left")
                .select(
                    F.col("client_id").cast(StringType()).alias("client_id"),
                    F.lit(as_of_str).cast(StringType()).alias("as_of"),
                    F.coalesce(F.col("order_count_90d"), F.lit(0)).cast(LongType()).alias("order_count_90d"),
                    F.coalesce(F.col("total_amount_90d"), F.lit(0)).cast(DecimalType(20, 6)).alias("total_amount_90d"),
                    F.when(
                        F.coalesce(F.col("order_count_90d"), F.lit(0)) > 0,
                        F.bround(
                            F.coalesce(F.col("total_amount_90d"), F.lit(0)) / F.col("order_count_90d"),
                            2,
                        ),
                    )
                    .otherwise(F.lit(0))
                    .cast(DecimalType(20, 2))
                    .alias("average_order_amount_90d"),
                    F.when(
                        F.col("last_order_date").isNotNull(),
                        F.datediff(as_of_date_lit, F.col("last_order_date")),
                    )
                    .otherwise(F.lit(-1))
                    .cast(LongType())
                    .alias("days_since_last_order"),
                    F.coalesce(F.col("distinct_stock_codes_90d"), F.lit(0)).cast(LongType()).alias("distinct_stock_codes_90d"),
                    F.when(
                        (F.coalesce(F.col("order_count_90d"), F.lit(0)) + F.coalesce(F.col("cancel_count_90d"), F.lit(0))) > 0,
                        F.bround(
                            F.coalesce(F.col("cancel_count_90d"), F.lit(0)).cast(DecimalType(20, 6))
                            / (
                                F.coalesce(F.col("order_count_90d"), F.lit(0))
                                + F.coalesce(F.col("cancel_count_90d"), F.lit(0))
                            ).cast(DecimalType(20, 6)),
                            6,
                        ),
                    )
                    .otherwise(F.lit(0))
                    .cast(DecimalType(10, 6))
                    .alias("return_rate_90d"),
                    F.coalesce(F.col("order_count_30d"), F.lit(0)).cast(LongType()).alias("order_count_30d"),
                    F.coalesce(F.col("total_amount_30d"), F.lit(0)).cast(DecimalType(20, 6)).alias("total_amount_30d"),
                )
            )
            frames.append(snap_df)

        if frames:
            out_df = frames[0]
            for f in frames[1:]:
                out_df = out_df.unionByName(f)
        else:
            out_df = spark.createDataFrame([], schema=FEATURES_SCHEMA)

        out_df.coalesce(1).write.mode("overwrite").parquet(f"s3a://{BUCKET_NAME}/offline/features/features_tmp")
        cleaned.unpersist()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
