"""Shared asset definitions, so every DAG names them the same way.

An asset is a named piece of data. A task that lists it in `outlets` announces
"this was updated" when it succeeds; a DAG scheduled on it runs in response.
"""

from airflow.sdk import Asset

# Landing zone: written by the ingestion DAGs
PREDICTION_FILES = Asset("predictions/landing/predictions")
ACTUALS_FILES = Asset("predictions/landing/actuals")
ODDS_FILES = Asset("predictions/landing/odds")
LEVEL1_DONE = Asset("predictions/landing/level1_done")
# Written by the Lakeflow pipeline
SILVER = Asset("predictions/silver")

# Written by dbt
GOLD = Asset("predictions/gold")
