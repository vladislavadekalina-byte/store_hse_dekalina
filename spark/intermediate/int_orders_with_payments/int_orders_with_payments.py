import argparse
import os
from datetime import date, timedelta

from pyspark.sql import SparkSession, functions as F


def write_window(spark, df, path, partition, start_date, load_date, include_null=False):
    df = df.persist()
    try:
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
                deleted = fs.delete(empty_path, True)
                if not deleted:
                    raise RuntimeError(f"Не удалось удалить пустую партицию {empty_path}")
    finally:
        df.unpersist()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--load-date", required=True, help="Дата загрузки YYYY-MM-DD")
    args = parser.parse_args()
    try:
        load_date = date.fromisoformat(args.load_date)
        if load_date.isoformat() != args.load_date:
            raise ValueError("ожидается YYYY-MM-DD")
    except ValueError as exc:
        parser.error(str(exc))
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
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    bucket = os.environ.get("S3_BUCKET", "de-course")
    try:
        orders = spark.read.parquet(f"s3a://{bucket}/staging/stg_orders").filter(
            (F.col("order_date") >= F.lit(start_date)) & (F.col("order_date") < F.lit(load_date))
        )
        payments = spark.read.parquet(f"s3a://{bucket}/staging/stg_payments").filter(
            ((F.col("paid_dt") >= F.lit(start_date)) & (F.col("paid_dt") < F.lit(load_date)))
            | F.col("paid_dt").isNull()
        )
        successful = (F.col("payment_status") == "success") & ~F.col("is_refund")
        order_payments = payments.groupBy("order_id").agg(
            F.count(F.when(successful, 1)).alias("successful_payments_count"),
            F.coalesce(F.sum(F.when(successful, F.col("amount"))), F.lit(0)).alias("paid_amount"),
            F.coalesce(-F.sum(F.when(F.col("is_refund"), F.col("amount"))), F.lit(0)).alias("refunded_amount"),
            F.min(F.when(successful, F.col("paid_at"))).alias("first_paid_at"),
            F.count(F.when(F.col("payment_status") == "success", 1)).alias("success_operations_count"),
            F.count(F.when(F.col("payment_status") == "failed", 1)).alias("failed_operations_count"),
            F.count(F.when(F.col("payment_status") == "pending", 1)).alias("pending_operations_count"),
        )
        joined = orders.join(order_payments, on="order_id", how="left")
        for column in ["successful_payments_count", "paid_amount", "refunded_amount",
                       "success_operations_count", "failed_operations_count", "pending_operations_count"]:
            joined = joined.withColumn(column, F.coalesce(F.col(column), F.lit(0)))
        df = joined.select(
            "order_id", "customer_id", "ordered_at", "order_date", "order_status", "order_amount", "is_test_order",
            "successful_payments_count", "paid_amount", "refunded_amount",
            (F.col("paid_amount") - F.col("refunded_amount")).alias("net_paid_amount"),
            "first_paid_at",
            ((F.col("order_status") == "paid") & (F.col("successful_payments_count") > 0)).alias("is_confirmed"),
            "success_operations_count", "failed_operations_count", "pending_operations_count",
        )
        write_window(spark, df, f"s3a://{bucket}/intermediate/int_orders_with_payments",
                     "order_date", start_date, load_date)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
