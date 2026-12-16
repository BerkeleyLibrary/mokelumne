"""Verify wiring and runtime parameters for the loop-based PDF workflow."""

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock

import pytest
from jinja2.nativetypes import NativeEnvironment

from mokelumne.dags.clean_up_create_pdfs import is_eligible
from mokelumne.util import pdf_batch, pdf_batch_ocr, pdf_creation_cleanup_utils
from test.util.dag_helper import get_dag

DAG = get_dag("create_pdfs")
BATCH = "process_batch"
DOCUMENT = f"{BATCH}.process_document"


def test_only_current_manifest_is_mapped():
    """The loop maps one manifest and the tail waits for all mapped outcomes."""
    assert DAG.max_active_runs == 1
    assert DAG.is_paused_upon_creation
    assert DAG.params["batch_size"] == 100
    assert DAG.params["max_total_poll_time"] == 172800
    loop = DAG.task_group.children[BATCH]
    assert loop.max_iterations == pdf_batch.MAX_DOCUMENTS
    assert loop.terminal_task_id == f"{BATCH}.write_report"
    assert loop.gate_task_id == f"{BATCH}.finish_batches"
    assert {task.task_id for task in loop.children[DOCUMENT].iter_mapped_dependencies()} == {
        f"{BATCH}.load_manifest",
    }
    report = DAG.get_task(loop.terminal_task_id)
    assert report.trigger_rule == "all_done"
    assert f"{DOCUMENT}.return_document_status" in report.upstream_task_ids
    summary = DAG.get_task("publish_run_report")
    assert summary.trigger_rule == "all_done"
    assert "confirm_loop_completed" in summary.upstream_task_ids


def test_processing_deadlines():
    """Give image preparation and reporting their explicit execution limits."""
    submit = DAG.get_task(f"{DOCUMENT}.submit_ocr_job")
    sensor = DAG.get_task(f"{DOCUMENT}.await_job_completion")
    assert isinstance(submit, pdf_batch_ocr.BatchSubmitOcrJobOperator)
    assert isinstance(sensor, pdf_batch_ocr.BatchOcrJobSensor)
    assert DAG.get_task(f"{DOCUMENT}.prepare_images").execution_timeout == timedelta(hours=2)
    assert sensor.execution_timeout == timedelta(minutes=15)
    assert DAG.get_task("preflight").execution_timeout == timedelta(minutes=30)
    assert DAG.get_task("publish_run_report").execution_timeout == timedelta(minutes=30)


def test_numeric_document_labels_remain_strings():
    """Keep numeric directory names valid as Airflow map-index labels."""
    document = {"source": "/source/1234", "output": "1234.pdf"}
    context = SimpleNamespace(document=document, op_kwargs={"document": document})
    for name in ("prepare_workspace", "submit_ocr_job"):
        index = DAG.get_task(f"{DOCUMENT}.{name}").map_index_template
        assert NativeEnvironment().from_string(index).render(task=context) == "1234"


@pytest.mark.parametrize(
    "state, age, success_cleanup, eligible",
    [
        ("running", 45, True, False),
        ("queued", 45, True, False),
        ("success", 1, True, True),
        ("success", 1, False, False),
        ("failed", 1, True, False),
        ("failed", 30, False, True),
        ("success", 90, False, True),
        ("failed", 91, True, False),
    ],
)
def test_cleanup_requires_terminal_run_in_window(state, age, success_cleanup, eligible):
    """Honor both retention boundaries and terminal-only success cleanup."""
    now = datetime.now(timezone.utc)
    session = Mock()
    session.get.return_value.json.return_value = {
        "state": state, "end_date": (now - timedelta(days=age)).isoformat(),
    }
    assert is_eligible(
        session, "http://airflow.test/run", now - timedelta(days=30),
        now - timedelta(days=90), success_cleanup,
    ) is eligible


@pytest.mark.parametrize("dry_run", [True, False])
def test_cleanup_checks_ocr_and_revalidates_run_state(monkeypatch, tmp_path, dry_run):
    """Preserve pending or recently cleared runs and honor dry-run mode."""
    candidate_ids = ["pending", "cleared", "ready"]
    for run_id in candidate_ids:
        directory = pdf_batch.scratch_directory(str(tmp_path), run_id)
        pdf_batch.write_atomic(
            directory / "snapshot.json", '{"settings": {"cleanup_after_successful_run": true}}',
        )
    cleanup_task = get_dag("clean_up_create_pdfs").get_task("clean_up").python_callable
    monkeypatch.setenv("AIRFLOW_VAR_PDF_CREATION_SCRATCH_BASE", str(tmp_path))
    monkeypatch.setitem(
        cleanup_task.__globals__, "get_current_context",
        lambda: {"params": {"max_days": 90, "cleanup_window": 30, "dry_run": dry_run}},
    )
    monkeypatch.setitem(
        cleanup_task.__globals__, "is_eligible",
        Mock(side_effect=[True, True, True] if dry_run else [True, True, False, True, True]),
    )
    monkeypatch.setattr(
        pdf_creation_cleanup_utils, "find_cleanup_runs", Mock(return_value=candidate_ids),
    )
    monkeypatch.setattr(
        pdf_creation_cleanup_utils, "get_api_session",
        Mock(return_value=("http://airflow.test", MagicMock())),
    )
    monkeypatch.setattr(pdf_batch_ocr, "jobs_are_terminal", lambda path: path.name != "pending")
    remove = Mock()
    monkeypatch.setattr(pdf_creation_cleanup_utils, "remove_run_directory", remove)

    cleanup_task()

    if dry_run:
        remove.assert_not_called()
    else:
        remove.assert_called_once_with(str(pdf_batch.scratch_directory(str(tmp_path), "ready")))
