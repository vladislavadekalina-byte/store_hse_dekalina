import argparse
import json
import os
from datetime import datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BUCKET = 'de-course'
P = lambda rel: f"s3a://{BUCKET}/{rel}"


def make_spark():
    b = (SparkSession.builder
         .config("spark.hadoop.fs.s3a.endpoint", os.environ.get('MINIO_ENDPOINT'))
         .config("spark.hadoop.fs.s3a.access.key", os.environ.get('MINIO_ROOT_USER'))
         .config("spark.hadoop.fs.s3a.secret.key", os.environ.get('MINIO_ROOT_PASSWORD'))
         .config("spark.hadoop.fs.s3a.path.style.access", "true")
         .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
         .config("spark.sql.sources.partitionOverwriteMode", "dynamic"))
    return b.getOrCreate()


def check_raw_customers(spark, load_date, s, e):
    df = spark.read.parquet(P("raw/customers"))
    dups = df.groupBy("customer_id").count().filter("count > 1").count()
    assert dups == 0, f"дубликаты customer_id: {dups} - снимок не идемпотентен"
    return f"OK: {df.count()} строк, дубликатов customer_id нет"


def check_raw_orders(spark, load_date, s, e):
    df = spark.read.parquet(P("raw/orders"))
    df_window = df.filter((F.col("order_created_dt") >= s) & (F.col("order_created_dt") < e))
    dups = df_window.groupBy("order_id", "order_created_dt").count().filter("count > 1").count()
    assert dups == 0, f"дубликаты order_id в окне [{s}; {e}): {dups}"
    n_window = df_window.count()
    n_outside = df.filter((F.col("order_created_dt") < s) | (F.col("order_created_dt") >= e)).count()
    return (f"OK: всего {df.count()} строк (вне окна от прошлых запусков: {n_outside}), "
            f"окно [{s}; {e}) = {n_window} строк, дубликатов нет")


def check_raw_payments(spark, load_date, s, e):
    df = spark.read.parquet(P("raw/payments"))
    df_window = df.filter(((F.col("paid_dt") >= s) & (F.col("paid_dt") < e)) | F.col("paid_dt").isNull())
    dups = df_window.groupBy("payment_id").count().filter("count > 1").count()
    assert dups == 0, f"дубликаты payment_id в окне [{s}; {e}) + pending: {dups}"
    n_pending = df.filter(F.col("paid_dt").isNull()).count()
    n_window = df_window.count()
    return (f"OK: всего {df.count()} строк, окно [{s}; {e}) + pending = {n_window} строк, "
            f"pending: {n_pending}, дубликатов нет")


def check_raw_events(spark, load_date, s, e):
    df = spark.read.parquet(P("raw/events"))
    default_parts = df.filter(F.col("event_dt").isNull()).count()
    assert default_parts == 0, "есть строки с пустым event_dt - проверь партиционирование"
    df_window = df.filter((F.col("event_dt") >= s) & (F.col("event_dt") < e))
    dups = df_window.groupBy("event_id").count().filter("count > 1").count()
    assert dups == 0, f"дубликаты event_id в окне [{s}; {e}): {dups}"
    n_window = df_window.count()
    n_outside = df.filter((F.col("event_dt") < s) | (F.col("event_dt") >= e)).count()
    return (f"OK: всего {df.count()} строк (вне окна от прошлых запусков: {n_outside}), "
            f"окно [{s}; {e}) = {n_window} строк, дубликатов event_id нет")


def check_raw_products(spark, load_date, s, e):
    df = spark.read.parquet(P("raw/products"))
    dups = df.groupBy("product_id").count().filter("count > 1").count()
    assert dups == 0, f"дубликаты product_id: {dups} - снимок не идемпотентен"
    n = df.count()
    return f"OK: {n} строк, дубликатов product_id нет"


def check_raw_product_categories(spark, load_date, s, e):
    df = spark.read.parquet(P("raw/product_categories"))
    dups = df.groupBy("category_id").count().filter("count > 1").count()
    assert dups == 0, f"дубликаты category_id: {dups} - снимок не идемпотентен"
    n = df.count()
    return f"OK: {n} строк, дубликатов category_id нет"


def check_raw_order_items(spark, load_date, s, e):
    df = spark.read.parquet(P("raw/order_items"))
    dups = df.groupBy("order_id", "product_id").count().filter("count > 1").count()
    assert dups == 0, f"дубликаты (order_id, product_id): {dups} - снимок не идемпотентен"
    n = df.count()
    return f"OK: {n} строк, дубликатов (order_id, product_id) нет"


def check_stg_orders(spark, load_date, s, e):
    path = P("staging/stg_orders")
    df = spark.read.parquet(path)
    assert len(df.columns) == 7, f"ожидалось 7 колонок, получено: {df.columns}"
    dtypes = dict(df.dtypes)
    assert dtypes["order_date"] == "date", f"order_date должен быть date, получен {dtypes['order_date']}"
    assert dtypes["ordered_at"] == "timestamp", "ordered_at должен быть timestamp"
    assert dtypes["is_test_order"] == "boolean", f"is_test_order должен быть boolean, получен {dtypes['is_test_order']}"
    df_window = df.filter((F.col("order_date") >= s) & (F.col("order_date") < e))
    n_src = (spark.read.parquet(P("raw/orders"))
             .filter((F.col("order_created_dt") >= s) & (F.col("order_created_dt") < e)).count())
    assert df_window.count() == n_src, \
        f"число строк за окно [{s}; {e}) разошлось: {n_src} -> {df_window.count()}"
    dups = df_window.groupBy("order_id", "order_date").count().filter("count > 1").count()
    assert dups == 0, f"дубликаты (order_id, order_date) в окне: {dups}"
    return (f"OK: {df_window.count()} строк за окно [{s}; {e}) - совпадает с источником, "
            f"схема корректна, дубликатов нет")


def check_stg_payments(spark, load_date, s, e):
    path = P("staging/stg_payments")
    df = spark.read.parquet(path)
    assert len(df.columns) == 7, f"ожидалось 7 колонок, получено {len(df.columns)}"
    dtypes = dict(df.dtypes)
    assert dtypes["is_refund"] == "boolean", f"is_refund должен быть boolean, получен {dtypes['is_refund']}"
    assert dtypes["paid_dt"] == "date", f"paid_dt должен быть date, получен {dtypes['paid_dt']}"
    df_window = df.filter(((F.col("paid_dt") >= s) & (F.col("paid_dt") < e)) | F.col("paid_dt").isNull())
    n_src = (spark.read.parquet(P("raw/payments"))
             .filter(((F.col("paid_dt") >= s) & (F.col("paid_dt") < e)) | F.col("paid_dt").isNull()).count())
    assert df_window.count() == n_src, \
        f"число строк за окно [{s}; {e}) разошлось: {n_src} -> {df_window.count()}"
    dups = df_window.groupBy("payment_id").count().filter("count > 1").count()
    assert dups == 0, f"дубликаты payment_id в окне + pending: {dups}"
    return f"OK: {df_window.count()} строк за окно [{s}; {e}) + pending - совпадает с источником, дубликатов нет"


def check_int_orders_with_payments(spark, load_date, s, e):
    path = P("intermediate/int_orders_with_payments")
    df = spark.read.parquet(path)
    assert len(df.columns) == 16, f"ожидалось 16 колонок, получено {len(df.columns)}"
    df_window = df.filter((F.col("order_date") >= s) & (F.col("order_date") < e))
    n_src = (spark.read.parquet(P("staging/stg_orders"))
             .filter((F.col("order_date") >= s) & (F.col("order_date") < e)).count())
    assert df_window.count() == n_src, \
        f"число строк за окно [{s}; {e}) разошлось: {n_src} -> {df_window.count()}"
    dups = df_window.groupBy("order_id", "order_date").count().filter("count > 1").count()
    assert dups == 0, f"дубликаты (order_id, order_date) в окне: {dups}"
    payments = spark.read.parquet(P("staging/stg_payments")).filter(
        ((F.col("paid_dt") >= s) & (F.col("paid_dt") < e)) | F.col("paid_dt").isNull()
    )
    payments.createOrReplaceTempView("payments")
    expected = spark.sql("""
        SELECT order_id,
            count(CASE WHEN payment_status = 'success' AND NOT is_refund THEN 1 END) AS successful_payments_count,
            coalesce(sum(CASE WHEN payment_status = 'success' AND NOT is_refund THEN amount END), 0) AS paid_amount,
            coalesce(-sum(CASE WHEN is_refund THEN amount END), 0) AS refunded_amount,
            min(CASE WHEN payment_status = 'success' AND NOT is_refund THEN paid_at END) AS first_paid_at,
            count(CASE WHEN payment_status = 'success' THEN 1 END) AS success_operations_count,
            count(CASE WHEN payment_status = 'failed' THEN 1 END) AS failed_operations_count,
            count(CASE WHEN payment_status = 'pending' THEN 1 END) AS pending_operations_count
        FROM payments GROUP BY order_id
    """)
    fields = expected.columns
    expected = df_window.select("order_id").join(expected, "order_id", "left")
    expected = expected.fillna(0, subset=["successful_payments_count", "paid_amount", "refunded_amount",
                                        "success_operations_count", "failed_operations_count", "pending_operations_count"])
    actual = df_window.select(*fields)
    assert actual.exceptAll(expected.select(*fields)).count() == 0, "неверные агрегаты платежей"
    bad_net = df_window.filter(~F.col("net_paid_amount").eqNullSafe(F.col("paid_amount") - F.col("refunded_amount")))
    assert bad_net.count() == 0, "неверный net_paid_amount"
    confirmed = (F.col("order_status") == "paid") & (F.col("successful_payments_count") > 0)
    assert df_window.filter(~F.col("is_confirmed").eqNullSafe(confirmed)).count() == 0, "неверный is_confirmed"
    return f"OK: {df_window.count()} строк за окно [{s}; {e}) - совпадает со stg_orders, дубликатов нет"


def check_fct_orders(spark, load_date, s, e):
    path = P("marts/fct_orders")
    df = spark.read.parquet(path)
    assert len(df.columns) == 12, f"ожидалось 12 колонок, получено {len(df.columns)}"
    df_window = df.filter((F.col("order_date") >= s) & (F.col("order_date") < e))
    df_int = (spark.read.parquet(P("intermediate/int_orders_with_payments"))
              .filter((F.col("order_date") >= s) & (F.col("order_date") < e)))
    n_expected = df_int.filter(F.col("is_test_order") == False).count()
    test_orders = df_int.filter(F.col("is_test_order")).select("order_id")
    assert df_window.join(test_orders, "order_id").count() == 0, "в витрине есть тестовые заказы"
    assert df_window.count() == n_expected, \
        f"ожидалось {n_expected} строк за окно, получено {df_window.count()}"
    dups = df_window.groupBy("order_id", "order_date").count().filter("count > 1").count()
    assert dups == 0, f"дубликаты (order_id, order_date) в окне: {dups}"
    return (f"OK: {df_window.count()} строк за окно [{s}; {e}) - "
            f"int_orders_with_payments без тестовых заказов, дубликатов нет")


CHECKS = {
    "raw_customers":            check_raw_customers,
    "raw_orders":               check_raw_orders,
    "raw_payments":             check_raw_payments,
    "raw_events":               check_raw_events,
    "raw_products":             check_raw_products,
    "raw_product_categories":   check_raw_product_categories,
    "raw_order_items":          check_raw_order_items,
    "stg_orders":         check_stg_orders,
    "stg_payments":       check_stg_payments,
    "int_orders_with_payments": check_int_orders_with_payments,
    "fct_orders":               check_fct_orders,
}


def append_log(log_file, record):
    if not log_file:
        return
    os.makedirs(os.path.dirname(log_file) or ".", exist_ok=True)
    with open(log_file, "a", encoding="utf-8") as f:
        f.write(json.dumps(record, ensure_ascii=False) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", required=True, choices=sorted(CHECKS))
    parser.add_argument("--load-date", required=True)
    parser.add_argument("--log-file", default=None)
    parser.add_argument("--run-id", default=None)
    args = parser.parse_args()

    load_date = datetime.strptime(args.load_date, "%Y-%m-%d").date()
    start_date = load_date - timedelta(days=3)

    fn = CHECKS[args.check]
    spark = make_spark()
    spark.sparkContext.setLogLevel("ERROR")

    record = {
        "ts": datetime.now().isoformat(timespec="seconds"),
        "run_id": args.run_id,
        "load_date": args.load_date,
        "check": args.check,
    }
    try:
        record["status"] = "PASSED"
        record["message"] = fn(spark, load_date, start_date, load_date)
    except AssertionError as ex:
        record["status"] = "FAILED"
        record["message"] = str(ex)
    except Exception as ex:
        record["status"] = "ERROR"
        record["message"] = f"{type(ex).__name__}: {ex}"

    append_log(args.log_file, record)
    print(f"[{record['status']}] {args.check}: {record['message']}")
    spark.stop()
    exit(0 if record["status"] == "PASSED" else 1)
