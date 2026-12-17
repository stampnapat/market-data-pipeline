"""Run dbt after ingestion: staging -> intermediate -> marts, with tests.

Freshness and completeness checks live in data_checks.py, on a clock: here they would
only run when some source delivered, so a pipeline that stopped entirely stayed green.

Data-aware schedule: runs whenever any ingestion DAG reports fresh rows
(asset `ingested.<source>`), not on a clock. Each run is incremental and
idempotent, so being triggered by several sources in a morning is harmless.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from functools import reduce

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag

from pipeline_assets import ingested_asset, source_entries

DBT = "/opt/dbt-venv/bin/dbt"  # separate virtualenv, see docker/airflow/Dockerfile
PROJECT = "--project-dir /opt/pipeline/dbt --profiles-dir /opt/pipeline/dbt"

ANY_SOURCE_UPDATED = reduce(
    lambda a, b: a | b, [ingested_asset(e["name"]) for e in source_entries()]
)


@dag(
    dag_id="dbt_transform",
    schedule=ANY_SOURCE_UPDATED,
    start_date=datetime(2026, 11, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,  # never run two dbt builds against the warehouse at once
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "execution_timeout": timedelta(minutes=20),
    },
    tags=["transform", "dbt"],
)
def dbt_transform():
    # `dbt build` = seeds + models + tests in dependency order. A failing test stops the
    # models downstream of it. Gaps are only warnings here; data_checks fails on them.
    BashOperator(task_id="dbt_build", bash_command=f"{DBT} build {PROJECT}")


dbt_transform()
