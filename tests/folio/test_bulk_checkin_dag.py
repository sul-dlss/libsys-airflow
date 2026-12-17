import pytest

from libsys_airflow.dags import bulk_checkin as bulk_checkin_dag


@pytest.fixture
def dag():
    return bulk_checkin_dag.bulk_checkin()


def test_tasks(dag):
    assert set(dag.task_ids) == {
        "setup",
        "check_in",
        "send_report",
        "finished",
        "discard_folio_token",
    }


def test_check_ins_are_never_retried(dag):
    """A retry would check in again every barcode the failed attempt already had."""
    assert all(task.retries == 0 for task in dag.tasks)


def test_report_and_cleanup_run_however_the_check_in_ends(dag):
    assert dag.get_task("send_report").trigger_rule == "all_done"
    assert dag.get_task("discard_folio_token").trigger_rule == "all_done"


def test_a_failed_check_in_fails_the_run(dag):
    """Airflow takes a run's state from its leaves; finished needs check_in to succeed."""
    finished = dag.get_task("finished")

    assert finished.trigger_rule == "all_success"
    assert "check_in" in finished.upstream_task_ids
    assert {task.task_id for task in dag.leaves} == {"finished", "discard_folio_token"}
