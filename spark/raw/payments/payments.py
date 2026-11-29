import argparse
import os
from datetime import date, timedelta

from pyspark.sql import SparkSession, functions as F


def sink_has_data(spark, path):
    try:
        return spark.read.parquet(path).limit(1).count() > 0
    except Exception:
        return False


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
    jdbc = dict(
        url=f"jdbc:postgresql://postgres:5432/{os.environ['POSTGRES_DB']}",
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        driver="org.postgresql.Driver",
    )
    bucket = "de-course"
    path = f"s3a://{bucket}/raw/payments"
    if sink_has_data(spark, path):
        where = f"""
            WHERE ((paid_at >= '{start_date}'::timestamp AND paid_at < '{load_date}'::timestamp) OR paid_at IS NULL)
        """
    else:
        where = ""
    # paid_dt=NULL записывается в __HIVE_DEFAULT_PARTITION__.
    # Dynamic overwrite перезаписывает окно и NULL-партицию, сохраняя остальные даты.
    query = f"SELECT payment_id, order_id, paid_at, payment_status, amount FROM public.payments {where}"
    df = spark.read.format("jdbc").options(**jdbc).option("query", query).load()
    df = df.withColumn("paid_dt", F.to_date("paid_at"))
    write_window(spark, df, path, "paid_dt", start_date, load_date, include_null=True)
    print(f"Сохранено: {path}, окно [{start_date}; {load_date})")
    spark.stop()


if __name__ == "__main__":
    main()
