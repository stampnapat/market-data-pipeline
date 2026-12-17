"""Daily data checks that turn red on their own, on a clock rather than on new data.

dbt_transform runs only when an ingestion DAG delivers, so a check living there can't
notice that nothing is being delivered at all. Both tasks only read the warehouse.
"""

from __future__ import annotations

from datetime import UTC, datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag

DBT = "/opt/dbt-venv/bin/dbt"  # separate virtualenv, see docker/airflow/Dockerfile
# Own target and log paths: dbt_transform may be writing /tmp/dbt at the same time.
PROJECT = (
    "--project-dir /opt/pipeline/dbt --profiles-dir /opt/pipeline/dbt"
    " --target-path /tmp/dbt-checks/target --log-path /tmp/dbt-checks/logs"
)


@dag(
    dag_id="data_checks",
    schedule="0 3 * * *",  # after the 00:00 UTC ingestion runs have had time to finish
    start_date=datetime(2026, 12, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 0},
    tags=["checks", "dbt"],
)
def data_checks():
    BashOperator(
        task_id="source_freshness",
        bash_command=f"{DBT} source freshness {PROJECT}",
    )
    BashOperator(
        task_id="no_missing_crypto_days",
        bash_command=(
            f"{DBT} test {PROJECT} --select assert_no_missing_crypto_days"
            " --vars '{missing_day_severity: error}'"
        ),
    )


data_checks()
