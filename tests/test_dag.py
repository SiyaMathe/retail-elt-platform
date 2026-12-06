"""DAG integrity: the DAG imports cleanly and is wired the way the README says."""

from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]

pytest.importorskip("airflow")


@pytest.fixture(scope="module")
def dagbag():
    try:
        from airflow.dag_processing.dagbag import DagBag  # Airflow 3.1+
    except ImportError:
        from airflow.models import DagBag
    folder = str(REPO_ROOT / "dags")
    try:
        return DagBag(dag_folder=folder, include_examples=False)  # Airflow 2.x
    except TypeError:
        return DagBag(dag_folder=folder)  # Airflow 3.x: examples follow core.load_examples


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}


def test_dag_structure(dagbag):
    dag = dagbag.dags["retail_elt"]
    assert dag is not None
    assert {t.task_id for t in dag.tasks} == {"extract_load", "dbt_source_freshness", "dbt_build"}
    assert dag.max_active_runs == 1
    assert dag.catchup is False
    assert dag.get_task("dbt_build").upstream_task_ids == {"dbt_source_freshness"}
    assert dag.get_task("dbt_source_freshness").upstream_task_ids == {"extract_load"}


def test_loads_retry_and_run_one_at_a_time(dagbag):
    task = dagbag.dags["retail_elt"].get_task("extract_load")
    assert task.retries == 2
    assert task.max_active_tis_per_dagrun == 1
