"""Every DAG file parses, and the factory builds one DAG per configured source.

Needs Airflow, which isn't a dev dependency (its pins clash with dbt's): CI's
`dags` job installs it with Airflow's constraints; locally the test is skipped.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest
import yaml

pytest.importorskip("airflow")

ROOT = Path(__file__).resolve().parent.parent


@pytest.fixture(scope="module")
def dagbag():
    from airflow.models.dagbag import DagBag

    os.environ["PIPELINE_CONFIG"] = str(ROOT / "config" / "sources.yml")
    sys.path.insert(0, str(ROOT / "dags"))  # Airflow puts the DAGs folder on sys.path too
    return DagBag(dag_folder=str(ROOT / "dags"))


def test_every_dag_file_imports(dagbag):
    assert dagbag.import_errors == {}


def test_one_ingestion_dag_per_source_plus_dbt(dagbag):
    sources = {
        e["name"] for e in yaml.safe_load((ROOT / "config" / "sources.yml").read_text())["sources"]
    }
    assert sources | {"dbt_transform"} <= set(dagbag.dag_ids)
