"""Build and test the dbt models after every successful pipeline update.

Triggered by the SILVER asset. Runs `dbt build` (models and tests, in dependency
order) from a separate virtual environment, so dbt's packages never conflict with
Airflow's. A failing dbt test fails this DAG, which is what you want to be alerted on.

On success it updates the GOLD asset, for anything downstream (reports, the prop agent).
"""

from datetime import timedelta

import pendulum
from airflow.sdk import dag, task

from assets import GOLD, SILVER

DBT = "/usr/local/airflow/dbt_venv/bin/dbt"
PROJECT = "/usr/local/airflow/include/dbt"


@dag(
    schedule=[SILVER],
    start_date=pendulum.datetime(2026, 12, 1, tz="America/New_York"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["dbt", "orchestration"],
)
def dbt_build():

    @task.bash(outlets=[GOLD], env={"DBT_PROFILES_DIR": PROJECT}, append_env=True,
               execution_timeout=timedelta(minutes=45))
    def build() -> str:
        return f"cd {PROJECT} && {DBT} build --target-path /tmp/dbt_target --log-path /tmp/dbt_logs"

    build()


dbt_build()
