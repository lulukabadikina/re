import argparse
import os
from datetime import datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


BUCKET = 'de-course'
OUTPUT_PATH = f"s3a://{BUCKET}/intermediate/int_orders_with_payments"


spark = (
    SparkSession.builder
    .config("spark.hadoop.fs.s3a.endpoint", os.environ.get('MINIO_ENDPOINT'))
    .config("spark.hadoop.fs.s3a.access.key", os.environ.get('MINIO_ROOT_USER'))
    .config("spark.hadoop.fs.s3a.secret.key", os.environ.get('MINIO_ROOT_PASSWORD'))
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.sql.sources.partitionOverwriteMode", "dynamic")  # перезапись только затронутых партиций

    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

parser = argparse.ArgumentParser()
parser.add_argument("--load-date", required=True, help="Дата запуска загрузки, ГГГГ-ММ-ДД")
args = parser.parse_args()

load_date = datetime.strptime(args.load_date, "%Y-%m-%d").date()
start_date = load_date - timedelta(days=3)

orders = (
    spark.read.parquet(f"s3a://{BUCKET}/staging/stg_orders")
    .filter((F.col("order_date") >= start_date) & (F.col("order_date") < load_date))
)
payments = (
    spark.read.parquet(f"s3a://{BUCKET}/staging/stg_payments")
    .filter(
        ((F.col("paid_dt") >= start_date) & (F.col("paid_dt") < load_date))
        | F.col("paid_dt").isNull()
    )
)

success = F.col("payment_status") == "success"
refund = F.col("is_refund")
successful_payment = success & ~refund
zero = F.lit(0)

order_payments = payments.groupBy("order_id").agg(
    F.count(F.when(successful_payment, 1)).alias("successful_payments_count"),
    F.coalesce(F.sum(F.when(successful_payment, F.col("amount"))), zero).alias("paid_amount"),
    F.coalesce(-F.sum(F.when(refund, F.col("amount"))), zero).alias("refunded_amount"),
    F.min(F.when(successful_payment, F.col("paid_at"))).alias("first_paid_at"),
    F.count(F.when(success, 1)).alias("success_operations_count"),
    F.count(F.when(F.col("payment_status") == "failed", 1)).alias("failed_operations_count"),
    F.count(F.when(F.col("payment_status") == "pending", 1)).alias("pending_operations_count"),
)

successful_count = F.coalesce(F.col("successful_payments_count"), zero)
paid_amount = F.coalesce(F.col("paid_amount"), zero)
refunded_amount = F.coalesce(F.col("refunded_amount"), zero)

result = orders.join(order_payments, on="order_id", how="left").select(
    "order_id",
    "customer_id",
    "ordered_at",
    "order_date",
    "order_status",
    "order_amount",
    "is_test_order",
    successful_count.alias("successful_payments_count"),
    paid_amount.alias("paid_amount"),
    refunded_amount.alias("refunded_amount"),
    (paid_amount - refunded_amount).alias("net_paid_amount"),
    "first_paid_at",
    ((F.col("order_status") == "paid") & (successful_count > 0)).alias("is_confirmed"),
    F.coalesce(F.col("success_operations_count"), zero).alias("success_operations_count"),
    F.coalesce(F.col("failed_operations_count"), zero).alias("failed_operations_count"),
    F.coalesce(F.col("pending_operations_count"), zero).alias("pending_operations_count"),
)

result.write.mode("overwrite").partitionBy("order_date").parquet(OUTPUT_PATH)
print(f"Сохранено: {OUTPUT_PATH}")
