"""The two AI agents, as the last steps of the chain. Both are triggered by GOLD
(a successful dbt build), then gate themselves so they only run when useful.

daily_model_report  Once a day, in the morning after the night's results are in:
                    runs the report agent and lands the report in the volume.
prop_agent_picks    On game days before tip-off, after each odds snapshot reaches gold:
                    gets the latest injury report, runs the prop agent, and lands its
                    verdicts in the volume so they can be graded later.

Outputs land under the landing volume:
    agent_outputs/reports/report_date=<date>/report__<date>.md   (+ snapshot json)
    agent_outputs/prop_agent/game_date=<date>/prop_agent__<stamp>.json
"""

import io
import json
import os
import subprocess
import sys
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pendulum
import requests
from airflow.sdk.exceptions import AirflowSkipException
from airflow.sdk import dag, task
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound

from assets import GOLD

EASTERN = ZoneInfo("America/New_York")
INCLUDE = Path("/usr/local/airflow/include")
LANDING = os.environ.get("LANDING_VOLUME", "/Volumes/predictions/raw/landing")
REPORT_STATE = f"{LANDING}/_state/report_agent.json"
INJURY_URL = "https://ak-static.cms.nba.com/referee/injury/Injury-Report_{t:%Y-%m-%d_%I_%M%p}.pdf"

DEFAULTS = {"retries": 1, "retry_delay": timedelta(minutes=5)}


def now_eastern() -> datetime:
    return datetime.now(EASTERN)


def run_agent(args: list[str], cwd: Path, timeout: int = 900) -> None:
    """Run an agent script with the container's environment (API keys, Databricks),
    printing its output into the task log as it runs."""
    if not (cwd / args[0]).exists():
        raise FileNotFoundError(f"{cwd / args[0]} not found. Copy the agent into airflow/include/.")
    process = subprocess.Popen([sys.executable, *args], cwd=cwd, env=os.environ.copy(),
                               stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    try:
        for line in process.stdout:
            print(line.rstrip())
        process.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        process.kill()
        raise RuntimeError(f"{args[0]} ran longer than {timeout} seconds and was stopped")
    if process.returncode != 0:
        raise RuntimeError(f"{args[0]} exited with code {process.returncode}")


def upload(w: WorkspaceClient, local: Path, remote: str) -> None:
    w.files.upload(remote, io.BytesIO(local.read_bytes()), overwrite=True)
    print(f"Landed {local.name} -> {remote}")


# ---------------------------------------------------------------------------
# Daily report
# ---------------------------------------------------------------------------

@dag(
    schedule=[GOLD],
    start_date=pendulum.datetime(2026, 12, 1, tz="America/New_York"),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULTS,
    tags=["agents", "reports"],
)
def daily_model_report():

    @task
    def gate() -> str:
        """Once per day, between 6 AM and 2 PM Eastern (after the morning actuals)."""
        now = now_eastern()
        if not 6 <= now.hour < 14:
            raise AirflowSkipException(f"Outside the report window ({now:%H:%M} ET)")
        w = WorkspaceClient()
        try:
            state = json.loads(w.files.download(REPORT_STATE).contents.read())
        except NotFound:
            state = {}
        if state.get("last_run_date") == now.date().isoformat():
            raise AirflowSkipException("Today's report is already done")
        return now.date().isoformat()

    @task
    def write_report(run_date: str) -> None:
        out = Path(f"/tmp/report_agent/{run_date}")
        run_agent(["report_agent.py", "--strict", "--out-dir", str(out)], cwd=INCLUDE / "report_agent")

        w = WorkspaceClient()
        for path in sorted(out.glob("*")):
            report_date = path.stem.split("__")[-1]
            upload(w, path, f"{LANDING}/agent_outputs/reports/report_date={report_date}/{path.name}")
        body = json.dumps({"last_run_date": run_date}).encode()
        w.files.upload(REPORT_STATE, io.BytesIO(body), overwrite=True)

    write_report(gate())


daily_model_report()


# ---------------------------------------------------------------------------
# Prop agent
# ---------------------------------------------------------------------------

@dag(
    schedule=[GOLD],
    start_date=pendulum.datetime(2026, 12, 1, tz="America/New_York"),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULTS,
    tags=["agents", "props"],
)
def prop_agent_picks():

    @task
    def gate() -> str:
        """Only between 11 AM and 7 PM Eastern: after lines are posted, before most tip-offs."""
        now = now_eastern()
        if not 11 <= now.hour < 19:
            raise AirflowSkipException(f"Outside the pick window ({now:%H:%M} ET)")
        return now.date().isoformat()

    @task
    def fetch_injury_report(game_date: str) -> str:
        """The latest league injury report, walking back in 15-minute steps."""
        now = now_eastern()
        t = now.replace(minute=now.minute - now.minute % 15, second=0, microsecond=0)
        for _ in range(16):
            url = INJURY_URL.format(t=t)
            response = requests.get(url, timeout=30)
            if response.ok and response.content[:4] == b"%PDF":
                path = Path(f"/tmp/injury/{url.rsplit('/', 1)[-1]}")
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(response.content)
                w = WorkspaceClient()
                upload(w, path, f"{LANDING}/injury/report_date={game_date}/{path.name}")  # keep the raw PDF
                return str(path)
            t -= timedelta(minutes=15)
        raise AirflowSkipException("No injury report published in the last 4 hours")

    @task
    def run_prop_agent(pdf_path: str, game_date: str) -> None:
        out = Path(f"/tmp/prop_agent/{game_date}")
        run_agent(["prop_agent.py", "--injury-pdf", pdf_path, "--out-dir", str(out), "--essay"],
                  cwd=INCLUDE / "prop_agent")
        w = WorkspaceClient()
        for path in sorted(out.glob("prop_agent__*.json")):
            upload(w, path, f"{LANDING}/agent_outputs/prop_agent/game_date={game_date}/{path.name}")

    game_date = gate()
    run_prop_agent(fetch_injury_report(game_date), game_date)


prop_agent_picks()