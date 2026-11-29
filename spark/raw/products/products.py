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
        .getOrCreate()
    )
    jdbc = dict(
        url=f"jdbc:postgresql://postgres:5432/{os.environ['POSTGRES_DB']}",
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        driver="org.postgresql.Driver",
    )
    bucket = "de-course"
    query = "SELECT product_id, category, brand, product_name FROM public.products"
    df = spark.read.format("jdbc").options(**jdbc).option("query", query).load()
    path = f"s3a://{bucket}/raw/products"
    df.write.mode("overwrite").parquet(path)
    print(f"Сохранено: {path}")
    spark.stop()


if __name__ == "__main__":
    main()
