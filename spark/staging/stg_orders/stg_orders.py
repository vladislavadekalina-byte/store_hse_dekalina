import argparse
import os
from datetime import date, timedelta

from pyspark.sql import SparkSession, functions as F


def write_window(spark, df, path, partition, start_date, load_date, include_null=False):
    df = df.persist()
    dates = []
    for row in df.select(partition).distinct().collect():
        dates.append(row[0])

    df.write.mode("overwrite").partitionBy(partition).parquet(path)

    window_dates = []
    for i in range((load_date - start_date).days):
        window_dates.append(start_date + timedelta(days=i))
    if include_null:
        window_dates.append(None)

    for day in window_dates:
        if day in dates:
            continue
        if day is None:
            folder = "__HIVE_DEFAULT_PARTITION__"
        else:
            folder = day.isoformat()
        empty_path = spark._jvm.org.apache.hadoop.fs.Path(f"{path}/{partition}={folder}")
        fs = empty_path.getFileSystem(spark._jsc.hadoopConfiguration())
        if fs.exists(empty_path):
            fs.delete(empty_path, True)
    df.unpersist()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--load-date", required=True, help="Дата загрузки YYYY-MM-DD")
    args = parser.parse_args()
    load_date = date.fromisoformat(args.load_date)
    start_date = load_date - timedelta(days=3)
    spark = (
        SparkSession.builder
        .config("spark.hadoop.fs.s3a.endpoint", os.environ["MINIO_ENDPOINT"])
        .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    bucket = "de-course"
    source = spark.read.parquet(f"s3a://{bucket}/raw/orders").filter(
        (F.col("order_created_dt") >= F.lit(start_date))
        & (F.col("order_created_dt") < F.lit(load_date))
    )
    df = source.select(
        "order_id", "customer_id",
        F.col("order_created_at").cast("timestamp").alias("ordered_at"),
        F.to_date("order_created_at").alias("order_date"),
        F.col("status").alias("order_status"),
        F.col("total_amount").alias("order_amount"),
        (F.col("status") == "test").alias("is_test_order"),
    )
    write_window(spark, df, f"s3a://{bucket}/staging/stg_orders", "order_date", start_date, load_date)
    spark.stop()


if __name__ == "__main__":
    main()
