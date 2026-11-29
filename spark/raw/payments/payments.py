import argparse
import os
from datetime import datetime, timedelta

from pyspark.sql import functions as F
from pyspark.sql import SparkSession
from pyspark.errors import AnalysisException


PG = dict(
    host='postgres',
    port=5432,
    dbname=os.environ.get('POSTGRES_DB'),
    user=os.environ.get('POSTGRES_USER'),
    password=os.environ.get('POSTGRES_PASSWORD'),
)

BUCKET = 'de-course'
PAYMENTS_PATH = f"s3a://{BUCKET}/raw/payments"


def sink_has_data(spark: SparkSession, path: str) -> bool:
    """True, если в приёмнике уже есть данные."""
    try:
        return spark.read.parquet(path).limit(1).count() > 0
    except AnalysisException as exc:
        if exc.getErrorClass() in {"PATH_NOT_FOUND", "UNABLE_TO_INFER_SCHEMA"}:
            return False
        raise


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

parser = argparse.ArgumentParser()
parser.add_argument("--load-date", required=True, help="Дата запуска загрузки, ГГГГ-ММ-ДД")
args = parser.parse_args()

load_date = datetime.strptime(args.load_date, "%Y-%m-%d").date()
start_date = load_date - timedelta(days=3)

jdbc = dict(
    url=f"jdbc:postgresql://{PG['host']}:{PG['port']}/{PG['dbname']}",
    user=PG['user'],
    password=PG['password'],
    driver='org.postgresql.Driver',
)

if sink_has_data(spark, PAYMENTS_PATH):
    print(f"Приёмник не пуст — инкремент [{start_date}; {load_date})")
    where = f"""
        WHERE ((paid_at >= '{start_date}'::timestamp
            AND paid_at <  '{load_date}'::timestamp)
           OR paid_at IS NULL)
    """
else:
    print("Данных в приёмнике нет — полная загрузка таблицы")
    where = ""


# Читаем данные за 3 последних дня (учебное допущение, что данные могут изменяться в течение 3-х дней)
query = f"""
    SELECT payment_id
         , order_id
         , paid_at
         , payment_status
         , amount
    FROM public.payments
    {where}
"""

df_payments = (
    spark.read.format("jdbc")
    .option("query", query)
    .options(**jdbc)
    .load()
)

# Партиционирование: paid_dt = date(paid_at)
df_payments = df_payments.withColumn("paid_dt", F.to_date("paid_at"))

# Dynamic overwrite заменяет записанные партиции, сохраняя историю вне окна.
df_payments.persist()
try:
    df_payments.write.mode("overwrite").partitionBy("paid_dt").parquet(PAYMENTS_PATH)

    # Когда последняя строка с paid_at IS NULL получила дату, Spark не запишет пустую NULL-партицию. Удаляем только её после успешной записи.
    if df_payments.filter(F.col("paid_dt").isNull()).isEmpty():
        path = spark._jvm.org.apache.hadoop.fs.Path(
            f"{PAYMENTS_PATH}/paid_dt=__HIVE_DEFAULT_PARTITION__"
        )
        fs = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
        if fs.exists(path) and not fs.delete(path, True):
            raise RuntimeError(f"Не удалось очистить партицию {path}")
finally:
    df_payments.unpersist()

print(f"Сохранено: {PAYMENTS_PATH}")
