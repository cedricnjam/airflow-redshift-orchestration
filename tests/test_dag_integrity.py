"""Runs only where Apache Airflow is installed (CI); skipped otherwise."""
import pytest

pytest.importorskip("airflow")

from pathlib import Path  # noqa: E402

from airflow.models import DagBag  # noqa: E402

DAGS = Path(__file__).resolve().parents[1] / "dags"


def test_dag_imports_without_errors():
    bag = DagBag(dag_folder=str(DAGS), include_examples=False)
    assert not bag.import_errors, bag.import_errors
    dag = bag.dags.get("music_warehouse")
    assert dag is not None


def test_dag_topology():
    bag = DagBag(dag_folder=str(DAGS), include_examples=False)
    dag = bag.dags.get("music_warehouse")
    ids = set(dag.task_ids)
    assert {"create_tables", "staging.stage_events", "staging.stage_songs", "load_songplays",
            "dimensions.load_users", "load_time", "data_quality"} <= ids
    assert dag.get_task("data_quality").upstream_task_ids >= {"load_time"}
