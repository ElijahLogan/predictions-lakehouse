"""Run the Lakeflow pipeline (bronze + silver) whenever new files land.

Triggered by any of the three landing assets. While a run is in progress, new
landing events queue up and trigger one more run when it finishes, so a burst of
files becomes at most one extra update, not many.

On success it updates the SILVER asset, which triggers the dbt DAG.
"""

import time
from datetime import timedelta

import pendulum
from airflow.sdk import Variable, dag, task
from databricks.sdk import WorkspaceClient

from assets import LEVEL1_DONE, SILVER
DONE = {"COMPLETED"}
FAILED = {"FAILED", "CANCELED"}
POLL_SECONDS = 30


@dag(
    schedule=(LEVEL1_DONE),   # any of them
    start_date=pendulum.datetime(2026, 12, 1, tz="America/New_York"),
    catchup=False,
    max_active_runs=1,                 # never two pipeline updates at once
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},
    tags=["databricks", "orchestration"],
)
def run_predictions_pipeline():

    @task(outlets=[SILVER], execution_timeout=timedelta(hours=1))
    def run_pipeline_update() -> dict:
        pipeline_id = Variable.get("predictions_pipeline_id")
        w = WorkspaceClient()

        update_id = w.pipelines.start_update(pipeline_id=pipeline_id, full_refresh=False).update_id
        print(f"Started pipeline update {update_id}")

        while True:
            state = w.pipelines.get_update(pipeline_id=pipeline_id, update_id=update_id).update.state.value
            print(f"Pipeline update {update_id}: {state}")
            if state in DONE:
                return {"pipeline_id": pipeline_id, "update_id": update_id, "state": state}
            if state in FAILED:
                raise RuntimeError(f"Pipeline update {update_id} ended {state}. "
                                   f"Open the pipeline in Databricks to see which table failed.")
            time.sleep(POLL_SECONDS)

    run_pipeline_update()


run_predictions_pipeline()
