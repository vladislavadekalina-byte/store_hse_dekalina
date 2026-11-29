import argparse
import json
import os
import uuid
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from pyspark.sql import SparkSession, functions as F


RAW_COLUMNS = {
    "customers": "customer_id registered_at city acquisition_channel".split(),
    "products": "product_id category brand product_name".split(),
    "product_categories": "category_id parent_category_id category_name".split(),
    "order_items": "order_id product_id quantity unit_price discount_amount".split(),
    "orders": "order_id customer_id order_created_at status total_amount".split(),
    "payments": "payment_id order_id paid_at payment_status amount".split(),
    "events": "event_id customer_id event_time event_type product_id session_id".split(),
}
RAW_KEYS = {
    "customers": ["customer_id"], "products": ["product_id"],
    "product_categories": ["category_id"], "order_items": ["order_id", "product_id"],
    "orders": ["order_id"], "payments": ["payment_id"], "events": ["event_id"],
}
PARTITIONS = {
    "orders": ("order_created_at", "order_created_dt"),
    "payments": ("paid_at", "paid_dt"),
    "events": ("event_time", "event_dt"),
}
FACT_COLUMNS = """order_id customer_id order_date ordered_at order_status order_amount
paid_amount refunded_amount net_paid_amount successful_payments_count first_paid_at is_confirmed""".split()
PIPELINE = ["raw_orders", "raw_payments", "stg_orders", "stg_payments",
            "int_orders_with_payments", "fct_orders"]
CHECKS = ["raw_" + name for name in RAW_COLUMNS] + PIPELINE[2:]


def window(df, column, start, end, include_null=False):
    condition = (F.col(column) >= F.lit(start)) & (F.col(column) < F.lit(end))
    if include_null:
        condition = condition | F.col(column).isNull()
    return df.filter(condition)


def unique_keys(df, keys):
    for key in keys:
        nulls = df.filter(F.col(key).isNull()).count()
        assert nulls == 0, f"ключ {key}: ожидалось 0 NULL, фактически {nulls}"
    duplicates = df.groupBy(*keys).count().filter(F.col("count") > 1).count()
    assert duplicates == 0, f"ключ {keys}: ожидалось 0 дубликатов, фактически {duplicates}"


def assert_rows(actual, expected):
    assert set(actual.columns) == set(expected.columns), (
        f"колонки: ожидалось {expected.columns}, фактически {actual.columns}"
    )
    actual = actual.select(*expected.columns)
    n_actual, n_expected = actual.count(), expected.count()
    assert n_actual == n_expected, f"число строк: ожидалось {n_expected}, фактически {n_actual}"
    differences = actual.exceptAll(expected).unionByName(expected.exceptAll(actual))
    sample = differences.take(1)
    assert not sample, f"значения строк различаются, пример: {sample}"
    return f"ожидалось {n_expected} строк, фактически {n_actual}; значения совпадают"


def check_types(df, types):
    actual = dict(df.dtypes)
    for column, dtype in types.items():
        assert actual.get(column) == dtype, (
            f"тип {column}: ожидалось {dtype}, фактически {actual.get(column)}"
        )


def read(spark, relation, start=None, end=None, partition=None, include_null=False):
    bucket = os.environ.get("S3_BUCKET", "de-course")
    df = spark.read.parquet(f"s3a://{bucket}/{relation}")
    if partition:
        df = window(df, partition, start, end, include_null)
    return df


def jdbc_source(spark, query):
    return (spark.read.format("jdbc")
            .option("url", f"jdbc:postgresql://{os.environ.get('POSTGRES_HOST', 'postgres')}:"
                    f"{os.environ.get('POSTGRES_PORT', '5432')}/{os.environ['POSTGRES_DB']}")
            .option("user", os.environ["POSTGRES_USER"])
            .option("password", os.environ["POSTGRES_PASSWORD"])
            .option("driver", "org.postgresql.Driver")
            .option("query", query).load())


def check_raw(spark, name, start, end):
    columns = RAW_COLUMNS[name]
    where = ""
    if name in PARTITIONS:
        timestamp, partition = PARTITIONS[name]
        where = f"WHERE ({timestamp} >= '{start}'::timestamp AND {timestamp} < '{end}'::timestamp)"
        if name == "payments":
            where = f"WHERE ((paid_at >= '{start}'::timestamp AND paid_at < '{end}'::timestamp) OR paid_at IS NULL)"
        actual = read(spark, "raw/" + name, start, end, partition, name == "payments")
        check_types(actual, {partition: "date", timestamp: "timestamp"})
    else:
        actual = read(spark, "raw/" + name)
    expected = jdbc_source(spark, f"SELECT {', '.join(columns)} FROM public.{name} {where}")
    if name in PARTITIONS:
        expected = expected.withColumn(partition, F.to_date(timestamp))
    unique_keys(actual, RAW_KEYS[name])
    if name == "events":
        assert actual.filter(F.col("event_dt").isNull()).count() == 0, "event_dt не должен быть NULL"
    return assert_rows(actual, expected)


def check_stg_orders(spark, start, end):
    source = read(spark, "raw/orders", start, end, "order_created_dt")
    source.createOrReplaceTempView("raw_orders")
    expected = spark.sql("""
        SELECT order_id, customer_id, CAST(order_created_at AS TIMESTAMP) AS ordered_at,
               CAST(order_created_at AS DATE) AS order_date, status AS order_status,
               total_amount AS order_amount, status = 'test' AS is_test_order
        FROM raw_orders
    """)
    actual = read(spark, "staging/stg_orders", start, end, "order_date")
    check_types(actual, {"order_date": "date", "ordered_at": "timestamp", "is_test_order": "boolean"})
    unique_keys(actual, ["order_id"])
    return assert_rows(actual, expected)


def check_stg_payments(spark, start, end):
    source = read(spark, "raw/payments", start, end, "paid_dt", True)
    source.createOrReplaceTempView("raw_payments")
    expected = spark.sql("""
        SELECT payment_id, order_id, CAST(paid_at AS TIMESTAMP) AS paid_at, payment_status, amount,
               payment_status = 'success' AND amount < 0 AS is_refund,
               CAST(paid_at AS DATE) AS paid_dt
        FROM raw_payments
    """)
    actual = read(spark, "staging/stg_payments", start, end, "paid_dt", True)
    check_types(actual, {"paid_dt": "date", "paid_at": "timestamp", "is_refund": "boolean"})
    unique_keys(actual, ["payment_id"])
    return assert_rows(actual, expected)


def expected_intermediate(spark, start, end):
    read(spark, "staging/stg_orders", start, end, "order_date").createOrReplaceTempView("orders")
    read(spark, "staging/stg_payments", start, end, "paid_dt", True).createOrReplaceTempView("payments")
    return spark.sql("""
        WITH p AS (
            SELECT order_id,
                count(CASE WHEN payment_status = 'success' AND NOT is_refund THEN 1 END) AS successful_payments_count,
                sum(CASE WHEN payment_status = 'success' AND NOT is_refund THEN amount END) AS paid_amount,
                -sum(CASE WHEN is_refund THEN amount END) AS refunded_amount,
                min(CASE WHEN payment_status = 'success' AND NOT is_refund THEN paid_at END) AS first_paid_at,
                count(CASE WHEN payment_status = 'success' THEN 1 END) AS success_operations_count,
                count(CASE WHEN payment_status = 'failed' THEN 1 END) AS failed_operations_count,
                count(CASE WHEN payment_status = 'pending' THEN 1 END) AS pending_operations_count
            FROM payments GROUP BY order_id
        )
        SELECT o.*, coalesce(p.successful_payments_count, 0) AS successful_payments_count,
            coalesce(p.paid_amount, 0) AS paid_amount, coalesce(p.refunded_amount, 0) AS refunded_amount,
            coalesce(p.paid_amount, 0) - coalesce(p.refunded_amount, 0) AS net_paid_amount,
            p.first_paid_at,
            o.order_status = 'paid' AND coalesce(p.successful_payments_count, 0) > 0 AS is_confirmed,
            coalesce(p.success_operations_count, 0) AS success_operations_count,
            coalesce(p.failed_operations_count, 0) AS failed_operations_count,
            coalesce(p.pending_operations_count, 0) AS pending_operations_count
        FROM orders o LEFT JOIN p ON o.order_id = p.order_id
    """)


def check_intermediate(spark, start, end):
    actual = read(spark, "intermediate/int_orders_with_payments", start, end, "order_date")
    assert len(actual.columns) == 16, f"ожидалось 16 колонок, фактически {len(actual.columns)}"
    check_types(actual, {"order_date": "date", "is_confirmed": "boolean"})
    unique_keys(actual, ["order_id", "order_date"])
    payments = read(spark, "staging/stg_payments", start, end, "paid_dt", True)
    no_payments = actual.join(payments.select("order_id").distinct(), "order_id", "left_anti")
    bad = no_payments.filter(
        (F.col("successful_payments_count") != 0) | (F.col("paid_amount") != 0)
        | (F.col("refunded_amount") != 0) | (F.col("net_paid_amount") != 0)
        | F.col("first_paid_at").isNotNull() | F.col("is_confirmed")
    ).count()
    assert bad == 0, f"ошибки для заказов без платежей: {bad}"
    return assert_rows(actual, expected_intermediate(spark, start, end))


def check_fact(spark, start, end):
    actual = read(spark, "marts/fct_orders", start, end, "order_date")
    assert len(actual.columns) == 12, f"ожидалось 12 колонок, фактически {len(actual.columns)}"
    check_types(actual, {"order_date": "date", "is_confirmed": "boolean"})
    unique_keys(actual, ["order_id", "order_date"])
    source = read(spark, "intermediate/int_orders_with_payments", start, end, "order_date")
    test_ids = source.filter(F.col("is_test_order")).select("order_id")
    assert actual.join(test_ids, "order_id").count() == 0, "в витрину попали тестовые заказы"
    expected = source.filter(~F.col("is_test_order")).select(*FACT_COLUMNS)
    return assert_rows(actual, expected)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", choices=["all", "pipeline"] + CHECKS, default="pipeline")
    parser.add_argument("--load-date", required=True)
    parser.add_argument("--log-file", default=str(Path(__file__).with_name("checks.log")))
    parser.add_argument("--run-id", default=None)
    args = parser.parse_args()
    try:
        end = date.fromisoformat(args.load_date)
        if end.isoformat() != args.load_date:
            raise ValueError("ожидается YYYY-MM-DD")
    except ValueError as exc:
        parser.error(str(exc))
    start = end - timedelta(days=3)
    run_id = args.run_id or uuid.uuid4().hex
    spark = (SparkSession.builder
             .config("spark.hadoop.fs.s3a.endpoint", os.environ["MINIO_ENDPOINT"])
             .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
             .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
             .config("spark.hadoop.fs.s3a.path.style.access", "true")
             .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    if args.check == "all":
        selected = CHECKS
    elif args.check == "pipeline":
        selected = PIPELINE
    else:
        selected = [args.check]
    failed = False
    try:
        for name in selected:
            record = {"ts": datetime.now(timezone.utc).isoformat(), "run_id": run_id,
                      "load_date": args.load_date, "check": name}
            try:
                if name.startswith("raw_"):
                    message = check_raw(spark, name[4:], start, end)
                elif name == "stg_orders":
                    message = check_stg_orders(spark, start, end)
                elif name == "stg_payments":
                    message = check_stg_payments(spark, start, end)
                elif name == "int_orders_with_payments":
                    message = check_intermediate(spark, start, end)
                else:
                    message = check_fact(spark, start, end)
                record.update(status="PASSED", message=message)
            except Exception as exc:
                failed = True
                record.update(status="FAILED", message=f"{type(exc).__name__}: {exc}")
            log = Path(args.log_file)
            log.parent.mkdir(parents=True, exist_ok=True)
            with log.open("a", encoding="utf-8") as stream:
                stream.write(json.dumps(record, ensure_ascii=False) + "\n")
            print(f"[{record['status']}] {name}: {record['message']}", flush=True)
    finally:
        spark.stop()
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
