from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.decorators import dag, task
from airflow.operators.python import get_current_context
from airflow.providers.trino.hooks.trino import TrinoHook

SQL_DIR = Path("/opt/hw3/sql")
TRINO_CONN_ID = "trino_shop"


def read_sql(filename: str) -> str:
    return (SQL_DIR / filename).read_text(encoding="utf-8")


def run_sql(sql: str) -> None:
    TrinoHook(trino_conn_id=TRINO_CONN_ID).run(sql, split_statements=True)


@dag(
    dag_id="hw3_shop",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 3, 1, tz="UTC"),
    end_date=pendulum.datetime(2026, 7, 11, tz="UTC"),
    catchup=True,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
)
def shop_pipeline():
    @task
    def staging():
        run_sql(read_sql("staging.sql"))

    @task
    def intermediate():
        run_sql(read_sql("intermediate.sql"))

    @task
    def facts():
        day = get_current_context()["ds"]
        run_sql(read_sql("facts.sql").replace("{{ ds }}", day))

    @task
    def dimensions():
        run_sql(read_sql("dimensions.sql"))

    @task
    def check():
        day = get_current_context()["ds"]
        sql = read_sql("check_day.sql").replace("{{ ds }}", day)
        violations = TrinoHook(trino_conn_id=TRINO_CONN_ID).get_records(sql)
        if violations:
            details = "\n".join(f"{issue}: {item}" for issue, item in violations)
            raise RuntimeError(f"Нарушения качества данных за {day}:\n{details}")

    staging() >> intermediate() >> facts() >> dimensions() >> check()


shop_pipeline()
