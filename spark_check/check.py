"""Проверки результатов Spark-пайплайна за указанную дату загрузки."""

import argparse
import json
import os
from datetime import datetime, timedelta
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


ROOT = "s3a://de-course"
RAW_TABLES = {
    "customers": ("customer_id", "registered_at", "city", "acquisition_channel"),
    "orders": ("order_id", "customer_id", "order_created_at", "status", "total_amount"),
    "payments": ("payment_id", "order_id", "paid_at", "payment_status", "amount"),
    "events": ("event_id", "customer_id", "event_time", "event_type", "product_id", "session_id"),
    "products": ("product_id", "category", "brand", "product_name"),
    "product_categories": ("category_id", "parent_category_id", "category_name"),
    "order_items": ("order_id", "product_id", "quantity", "unit_price", "discount_amount"),
}
RAW_PARTITIONS = {
    "orders": ("order_created_at", "order_created_dt"),
    "payments": ("paid_at", "paid_dt"),
    "events": ("event_time", "event_dt"),
}


def make_spark():
    return (
        SparkSession.builder
        .config("spark.hadoop.fs.s3a.endpoint", os.environ.get("MINIO_ENDPOINT"))
        .config("spark.hadoop.fs.s3a.access.key", os.environ.get("MINIO_ROOT_USER"))
        .config("spark.hadoop.fs.s3a.secret.key", os.environ.get("MINIO_ROOT_PASSWORD"))
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .getOrCreate()
    )


def read_window(spark, path, partition, start, end, include_null=False):
    date = F.col(partition)
    condition = (date >= start) & (date < end)
    if include_null:
        condition = condition | date.isNull()
    return spark.read.parquet(f"{ROOT}/{path}").filter(condition)


def assert_same_rows(actual, expected):
    # Parquet возвращает колонку партиции последней, поэтому выравниваем порядок.
    assert set(actual.columns) == set(expected.columns), (
        f"Ожидались колонки {expected.columns}, получены {actual.columns}"
    )
    tagged = actual.withColumn("_from_result", F.lit(True)).unionByName(
        expected.withColumn("_from_result", F.lit(False))
    )
    from_result = F.col("_from_result")
    counts = tagged.groupBy(*expected.columns).agg(
        F.count(F.when(from_result, 1)).alias("actual_count"),
        F.count(F.when(~from_result, 1)).alias("expected_count"),
    )
    # Сравниваем кратность строк и получаем общий счётчик одним Spark action.
    summary = counts.agg(
        F.coalesce(F.sum("actual_count"), F.lit(0)).alias("rows"),
        F.count(F.when(F.col("actual_count") > F.col("expected_count"), 1)).alias("extra"),
        F.count(F.when(F.col("expected_count") > F.col("actual_count"), 1)).alias("missing"),
    ).first()
    assert summary.extra == 0, "Есть лишние, изменённые или дублированные строки"
    assert summary.missing == 0, "Отсутствуют ожидаемые строки"
    return f"Строк: {summary.rows}, содержимое совпадает с эталоном"


def check_raw(spark, table, start, end):
    columns = ", ".join(RAW_TABLES[table])
    query = f"SELECT {columns} FROM public.{table}"
    path = f"raw/{table}"
    if table in RAW_PARTITIONS:
        timestamp, partition = RAW_PARTITIONS[table]
        include_null = table == "payments"
        predicate = f"({timestamp} >= TIMESTAMP '{start}' AND {timestamp} < TIMESTAMP '{end}')"
        if include_null:
            predicate = f"({predicate} OR {timestamp} IS NULL)"
        query += f" WHERE {predicate}"
        actual = read_window(spark, path, partition, start, end, include_null)
        assert dict(actual.dtypes)[partition] == "date", f"{partition} должна иметь тип date"
    else:
        actual = spark.read.parquet(f"{ROOT}/{path}")

    expected = (
        spark.read.format("jdbc")
        .option("url", f"jdbc:postgresql://postgres:5432/{os.environ['POSTGRES_DB']}")
        .option("user", os.environ["POSTGRES_USER"])
        .option("password", os.environ["POSTGRES_PASSWORD"])
        .option("driver", "org.postgresql.Driver")
        .option("query", query)
        .load()
    )
    if table in RAW_PARTITIONS:
        expected = expected.withColumn(partition, F.to_date(timestamp))
    if table == "events":
        assert spark.read.parquet(f"{ROOT}/{path}").filter("event_dt IS NULL").isEmpty(), (
            "События попали в NULL-партицию"
        )
    return assert_same_rows(actual, expected)


def check_stg_orders(spark, start, end):
    actual = read_window(spark, "staging/stg_orders", "order_date", start, end)
    dtypes = dict(actual.dtypes)
    assert dtypes["ordered_at"] == "timestamp", "ordered_at должен иметь тип timestamp"
    assert dtypes["order_date"] == "date", "order_date должен иметь тип date"
    assert dtypes["is_test_order"] == "boolean", "is_test_order должен иметь тип boolean"

    raw = read_window(spark, "raw/orders", "order_created_dt", start, end)
    expected = raw.selectExpr(
        "order_id", "customer_id", "CAST(order_created_at AS TIMESTAMP) AS ordered_at",
        "CAST(order_created_at AS DATE) AS order_date", "status AS order_status",
        "total_amount AS order_amount", "status = 'test' AS is_test_order",
    )
    return assert_same_rows(actual, expected)


def check_stg_payments(spark, start, end):
    actual = read_window(spark, "staging/stg_payments", "paid_dt", start, end, include_null=True)
    dtypes = dict(actual.dtypes)
    assert dtypes["is_refund"] == "boolean", "is_refund должен иметь тип boolean"
    assert dtypes["paid_dt"] == "date", "paid_dt должен иметь тип date"

    raw = read_window(spark, "raw/payments", "paid_dt", start, end, include_null=True)
    expected = raw.selectExpr(
        "payment_id", "order_id", "paid_at", "payment_status", "amount",
        "payment_status = 'success' AND amount < 0 AS is_refund", "TO_DATE(paid_at) AS paid_dt",
    )
    return assert_same_rows(actual, expected)


def check_int_orders_with_payments(spark, start, end):
    orders = read_window(spark, "staging/stg_orders", "order_date", start, end)
    payments = read_window(spark, "staging/stg_payments", "paid_dt", start, end, include_null=True)
    orders.createOrReplaceTempView("check_orders")
    payments.createOrReplaceTempView("check_payments")
    expected = spark.sql("""
        WITH order_payments AS (
            SELECT
                order_id,
                count(*) FILTER (WHERE payment_status = 'success' AND NOT is_refund)
                    AS successful_payments_count,
                sum(amount) FILTER (WHERE payment_status = 'success' AND NOT is_refund)
                    AS paid_amount,
                -(sum(amount) FILTER (WHERE is_refund)) AS refunded_amount,
                min(paid_at) FILTER (WHERE payment_status = 'success' AND NOT is_refund)
                    AS first_paid_at,
                count(*) FILTER (WHERE payment_status = 'success') AS success_operations_count,
                count(*) FILTER (WHERE payment_status = 'failed') AS failed_operations_count,
                count(*) FILTER (WHERE payment_status = 'pending') AS pending_operations_count
            FROM check_payments
            GROUP BY order_id
        )
        SELECT
            o.*,
            coalesce(p.successful_payments_count, 0) AS successful_payments_count,
            coalesce(p.paid_amount, 0) AS paid_amount,
            coalesce(p.refunded_amount, 0) AS refunded_amount,
            coalesce(p.paid_amount, 0) - coalesce(p.refunded_amount, 0) AS net_paid_amount,
            p.first_paid_at,
            o.order_status = 'paid' AND coalesce(p.successful_payments_count, 0) > 0 AS is_confirmed,
            coalesce(p.success_operations_count, 0) AS success_operations_count,
            coalesce(p.failed_operations_count, 0) AS failed_operations_count,
            coalesce(p.pending_operations_count, 0) AS pending_operations_count
        FROM check_orders o
        LEFT JOIN order_payments p ON p.order_id = o.order_id
    """)
    actual = read_window(spark, "intermediate/int_orders_with_payments", "order_date", start, end)
    return assert_same_rows(actual, expected)


def check_fct_orders(spark, start, end):
    source = read_window(spark, "intermediate/int_orders_with_payments", "order_date", start, end)
    expected = source.where("NOT is_test_order").select(
        "order_id", "customer_id", "order_date", "ordered_at", "order_status", "order_amount",
        "paid_amount", "refunded_amount", "net_paid_amount", "successful_payments_count",
        "first_paid_at", "is_confirmed",
    )
    actual = read_window(spark, "marts/fct_orders", "order_date", start, end)
    return assert_same_rows(actual, expected)


TRANSFORM_CHECKS = {
    "stg_orders": check_stg_orders,
    "stg_payments": check_stg_payments,
    "int_orders_with_payments": check_int_orders_with_payments,
    "fct_orders": check_fct_orders,
}


def log_result(log_file, record):
    if log_file is not None:
        log_file.parent.mkdir(parents=True, exist_ok=True)
        with log_file.open("a", encoding="utf-8") as output:
            output.write(json.dumps(record, ensure_ascii=False) + "\n")
    print(f"[{record['status']}] {record['check']}: {record['message']}", flush=True)


def main():
    checks = [*(f"raw_{name}" for name in RAW_TABLES), *TRANSFORM_CHECKS]
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", choices=checks, help="Отдельная проверка. По умолчанию все.")
    parser.add_argument("--load-date", required=True)
    parser.add_argument("--log-file", type=Path)
    parser.add_argument("--run-id", default=datetime.now().strftime("%Y%m%d_%H%M%S_%f"))
    args = parser.parse_args()

    end = datetime.strptime(args.load_date, "%Y-%m-%d").date()
    start = end - timedelta(days=3)
    passed = True
    spark = make_spark()
    spark.sparkContext.setLogLevel("WARN")
    try:
        for name in [args.check] if args.check else checks:
            record = {
                "ts": datetime.now().isoformat(timespec="seconds"),
                "run_id": args.run_id,
                "load_date": args.load_date,
                "check": name,
            }
            try:
                if name.startswith("raw_"):
                    message = check_raw(spark, name[4:], start, end)
                else:
                    message = TRANSFORM_CHECKS[name](spark, start, end)
                record.update(status="PASSED", message=message)
            except AssertionError as exc:
                record.update(status="FAILED", message=str(exc))
                passed = False
            except Exception as exc:
                record.update(status="ERROR", message=f"{type(exc).__name__}: {exc}")
                passed = False
            log_result(args.log_file, record)
    finally:
        spark.stop()
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
