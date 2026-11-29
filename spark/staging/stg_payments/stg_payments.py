import argparse
import os
from datetime import datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


BUCKET = 'de-course'
STG_PAYMENTS_PATH = f"s3a://{BUCKET}/staging/stg_payments"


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


# source: raw/payments (партиционирован по paid_dt), partition pruning по окну инкремента.
# ⚠️ pending-платежи (paid_dt IS NULL -> __HIVE_DEFAULT_PARTITION__) перечитываем ВСЕГДА
df_payments = (
    spark.read.parquet(f"s3a://{BUCKET}/raw/payments")
    .filter(
        ((F.col("paid_dt") >= start_date) & (F.col("paid_dt") < load_date))
        | F.col("paid_dt").isNull()
    )
)

df_stg_payments = (
    df_payments.select(
        F.col("payment_id"),
        F.col("order_id"),
        F.col("paid_at"),
        F.col("payment_status"),
        F.col("amount"),
        ((F.col("payment_status") == "success") & (F.col("amount") < 0)).alias("is_refund"),
    )
)

# Колонка партиционирования: paid_at IS NULL -> партиция __HIVE_DEFAULT_PARTITION__
df_stg_payments = df_stg_payments.withColumn("paid_dt", F.to_date("paid_at"))

# Dynamic overwrite заменяет записанные партиции, сохраняя историю вне окна.
df_stg_payments.write.mode("overwrite").partitionBy("paid_dt").parquet(STG_PAYMENTS_PATH)

# Когда последняя строка с paid_at IS NULL получила дату, Spark не запишет
# пустую NULL-партицию. Удаляем только её после успешной записи.
if df_stg_payments.filter(F.col("paid_dt").isNull()).isEmpty():
    path = spark._jvm.org.apache.hadoop.fs.Path(
        f"{STG_PAYMENTS_PATH}/paid_dt=__HIVE_DEFAULT_PARTITION__"
    )
    fs = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    if fs.exists(path) and not fs.delete(path, True):
        raise RuntimeError(f"Не удалось очистить партицию {path}")

print(f"Сохранено: {STG_PAYMENTS_PATH}")
