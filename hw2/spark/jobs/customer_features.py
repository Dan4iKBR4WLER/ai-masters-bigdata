from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum, countDistinct, bround, upper

def main():
    spark = SparkSession.builder.appName("online_retail_features").getOrCreate()
    sc = spark.sparkContext
    sc.setLogLevel("WARN")
    
    hadoop_conf = sc._jsc.hadoopConfiguration()
    hadoop_conf.set("fs.s3a.endpoint", "http://seaweedfs:8333")
    hadoop_conf.set("fs.s3a.path.style.access", "true")
    hadoop_conf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    hadoop_conf.set("fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.AnonymousAWSCredentialsProvider")
    hadoop_conf.set("fs.s3a.connection.timeout", "60000")
    hadoop_conf.set("fs.s3a.connection.maximum", "100")
    hadoop_conf.set("fs.s3a.attempts.maximum", "3")

    df = spark.read.option("header", "true").csv("s3a://hw2/input/sample.csv")

    df = df.filter(col("customer_id").isNotNull() & (col("customer_id") != ""))
    df = df.filter(col("quantity").cast("int") > 0)
    df = df.filter(col("unit_price").cast("decimal(20,6)") > 0)
    df = df.filter(~upper(col("invoice_id")).startswith("C"))

    df = df.withColumn("quantity", col("quantity").cast("int"))
    df = df.withColumn("unit_price", col("unit_price").cast("decimal(20,6)"))
    df = df.withColumn("total_price", col("quantity") * col("unit_price"))

    agg_df = df.groupBy("customer_id").agg(
        countDistinct("invoice_id").cast("long").alias("order_count"),
        sum("total_price").cast("decimal(20,6)").alias("total_amount")
    )

    agg_df = agg_df.withColumn(
        "average_order_amount",
        bround(col("total_amount") / col("order_count"), 2).cast("decimal(20,2)")
    )

    res_df = agg_df.select("customer_id", "order_count", "total_amount", "average_order_amount")
    res_df.write.mode("overwrite").parquet("s3a://hw2/features/")
    spark.stop()

if __name__ == "__main__":
    main()
