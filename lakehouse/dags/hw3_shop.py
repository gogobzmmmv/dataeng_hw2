from pathlib import Path
from datetime import timedelta

import pendulum

from airflow.decorators import dag, task
from airflow.operators.python import get_current_context
from airflow.providers.trino.hooks.trino import TrinoHook


@dag(
    dag_id="hw3_shop",
    start_date=pendulum.datetime(2026, 3, 1, tz="UTC"),
    end_date=pendulum.datetime(2026, 7, 11, tz="UTC"),
    schedule="@daily",
    catchup=True,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(seconds=30),
    },
)
def hw3_shop():

    @task
    def staging():
        sql = Path("/opt/hw3/sql/staging.sql").read_text(encoding="utf-8")
        hook = TrinoHook(trino_conn_id="trino_shop")
        hook.run(sql, split_statements=True)

    @task
    def intermediate():
        sql = Path("/opt/hw3/sql/intermediate.sql").read_text(encoding="utf-8")
        hook = TrinoHook(trino_conn_id="trino_shop")
        hook.run(sql, split_statements=True)

    @task
    def facts():
        day = get_current_context()["ds"]
        sql = Path("/opt/hw3/sql/facts.sql").read_text(encoding="utf-8")
        hook = TrinoHook(trino_conn_id="trino_shop")
        hook.run(sql.replace("{{ ds }}", day), split_statements=True)

    @task
    def dimensions():
        sql = Path("/opt/hw3/sql/dimensions.sql").read_text(encoding="utf-8")
        hook = TrinoHook(trino_conn_id="trino_shop")
        hook.run(sql, split_statements=True)

    @task
    def check():
        day = get_current_context()["ds"]
        sql = Path("/opt/hw3/sql/check_day.sql").read_text(encoding="utf-8")
        hook = TrinoHook(trino_conn_id="trino_shop")
        violations = hook.get_records(sql.replace("{{ ds }}", day))

        if violations:
            raise Exception(f"Check failed for {day}: {violations}")

    staging() >> intermediate() >> facts() >> dimensions() >> check()

hw3_shop()