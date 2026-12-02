import pendulum
from pathlib import Path

from airflow.decorators import dag, task
from airflow.operators.python import get_current_context
from airflow.providers.trino.hooks.trino import TrinoHook

SQL_DIR = Path("/opt/hw3/sql")

@task
def facts():
    day = get_current_context()["ds"]
    sql = (SQL_DIR / "facts.sql").read_text(encoding="utf-8")
    hook = TrinoHook(trino_conn_id="trino_shop")
    hook.run(sql.replace("{{ ds }}", day), split_statements=True)

@task
def staging():
    sql = (SQL_DIR / "staging.sql").read_text(encoding="utf-8")
    hook = TrinoHook(trino_conn_id="trino_shop")
    hook.run(sql, split_statements=True)

@task
def intermediate():
    sql = (SQL_DIR / "intermediate.sql").read_text(encoding="utf-8")
    hook = TrinoHook(trino_conn_id="trino_shop")
    hook.run(sql, split_statements=True)

@task
def dimensions():
    sql = (SQL_DIR / "dimensions.sql").read_text(encoding="utf-8")
    hook = TrinoHook(trino_conn_id="trino_shop")
    hook.run(sql, split_statements=True)

@task
def check():
    day = get_current_context()["ds"]
    sql = (SQL_DIR / "check_day.sql").read_text(encoding="utf-8")
    hook = TrinoHook(trino_conn_id="trino_shop")
    result = hook.get_records(sql.replace("{{ ds }}", day))
    if result != []:
        raise ValueError(f"За {day} найдено нарушение. {result}")



@dag(schedule="0 0 * * *", 
     catchup=True, 
     start_date=pendulum.datetime(2026, 3, 1, tz="UTC"), 
     end_date=pendulum.datetime(2026, 7, 11, tz="UTC"),
     max_active_runs=1,
     default_args={"retries": 10})

def hw3_shop():
    staging() >> intermediate() >> facts() >> dimensions() >> check()
hw3_shop()

