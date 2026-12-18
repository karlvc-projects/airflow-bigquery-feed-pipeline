"""Checks that every DAG imports cleanly. Runs only where Airflow is installed (e.g. `make airflow-test`)."""

from pathlib import Path

import pytest

pytest.importorskip("airflow")
pytest.importorskip("airflow.providers.google")

from airflow.models import DagBag  # noqa: E402

DAGS = Path(__file__).resolve().parents[1] / "dags"


def _dagbag() -> DagBag:
    try:  # Airflow 2.x
        return DagBag(dag_folder=str(DAGS), include_examples=False)
    except TypeError:  # Airflow 3.x dropped include_examples
        return DagBag(dag_folder=str(DAGS))


def test_dags_import_without_errors():
    bag = _dagbag()
    assert not bag.import_errors, bag.import_errors
    assert {"ingest_card_transactions", "ingest_customer_snapshot"} <= set(bag.dag_ids)


def test_task_order():
    dag = _dagbag().get_dag("ingest_card_transactions")
    chain = ["wait_for_file", "validate_file", "load_to_bigquery", "audit_row_count"]
    assert {t.task_id for t in dag.tasks} == set(chain)
    for upstream, downstream in zip(chain, chain[1:], strict=False):
        assert dag.get_task(upstream).downstream_task_ids == {downstream}
