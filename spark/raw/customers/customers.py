import os

from pyspark.sql import SparkSession


def main():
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
    jdbc = dict(
        url=f"jdbc:postgresql://{os.environ.get('POSTGRES_HOST', 'postgres')}:"
            f"{os.environ.get('POSTGRES_PORT', '5432')}/{os.environ['POSTGRES_DB']}",
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        driver="org.postgresql.Driver",
    )
    bucket = os.environ.get("S3_BUCKET", "de-course")
    try:
        # Маленький справочник загружается целиком без partitionBy; окно 3 дня не применяется.
        # sink_has_data не нужен: и первый, и повторный запуск полностью заменяют снимок.
        query = "SELECT customer_id, registered_at, city, acquisition_channel FROM public.customers"
        df = spark.read.format("jdbc").options(**jdbc).option("query", query).load()
        path = f"s3a://{bucket}/raw/customers"
        df.write.mode("overwrite").parquet(path)
        print(f"Сохранено: {path}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
