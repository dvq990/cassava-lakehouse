"""Structure checks for the Airflow DAG. Skipped when Airflow is not installed (the main CI job);
the local-stack CI job installs Airflow and also runs `airflow dags test` end to end."""

from pathlib import Path

import pytest

pytest.importorskip("airflow.models")  # the repo's airflow/ folder is not Airflow

from airflow.models import DagBag  # noqa: E402

DAGS = Path(__file__).resolve().parents[1] / "airflow" / "dags"


@pytest.fixture(scope="module")
def dag():
    bag = DagBag(dag_folder=str(DAGS))  # examples are off via AIRFLOW__CORE__LOAD_EXAMPLES
    assert bag.import_errors == {}
    return bag.get_dag("cassava_daily")


def test_dag_shape(dag):
    assert set(dag.task_ids) == {
        "generate_landing",
        "check_landing",
        "dbt_build",
        "price_alert_report",
        "build_rag_index",
    }
    assert dag.get_task("check_landing").upstream_task_ids == {"generate_landing"}
    assert dag.get_task("dbt_build").upstream_task_ids == {"check_landing"}
    assert dag.get_task("price_alert_report").upstream_task_ids == {"dbt_build"}
    assert dag.get_task("build_rag_index").upstream_task_ids == set()


def test_dag_is_safe_to_rerun(dag):
    assert dag.catchup is False and dag.max_active_runs == 1
    assert all(t.retries == 2 for t in dag.tasks)
