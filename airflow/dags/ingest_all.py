# airflow/dags/ingest_all.py
"""Level 1: run all three ingestion DAGs, wait for them to finish, then hand off to silver."""

import pendulum
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import dag, task

from assets import LEVEL1_DONE

INGESTION_DAGS = ["ingest_predictions", "daily_actuals", "daily_prop_lines"]


@dag(
    schedule="47 11,17 * * *",          # 11:47 AM and 5:47 PM Eastern
    start_date=pendulum.datetime(2026, 12, 1, tz="America/New_York"),
    catchup=False,
    max_active_runs=1,
    tags=["orchestration"],
)
def ingest_all():
    runs = [
        TriggerDagRunOperator(
            task_id=f"run_{dag_id}",
            trigger_dag_id=dag_id,
            wait_for_completion=True,
            poke_interval=30,
            allowed_states=["success"],
            failed_states=["failed"],
            execution_timeout=pendulum.duration(minutes=30),
        )
        for dag_id in INGESTION_DAGS
    ]

    @task(outlets=[LEVEL1_DONE], trigger_rule="none_failed_min_one_success")
    def level1_done() -> None:
        print("All three ingestion DAGs finished; handing off to the pipeline")

    runs >> level1_done()


ingest_all()