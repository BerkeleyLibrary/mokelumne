"""Tests for the PDF cleanup DAG."""

import json
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, Mock

import pytest
from airflow.providers.http.hooks.http import HttpHook

from mokelumne.util.pdf_batch_files import DISPATCH, OCR_JOB, batch_directories, write_batches

from test.util.dag_helper import get_dag

DAG = get_dag("clean_up_create_pdfs")


class TestPdfCleanup:
    """Tests for the PDF cleanup DAG."""

    def test_dag_tags(self):
        """Verify the PDF cleanup DAG has the expected tags."""
        assert set(DAG.tags) == {"pdf", "cleanup"}

    def test_calculate_cutoff(self, monkeypatch):
        """Calculate the cleanup cutoff and maximum lookback dates."""
        task = DAG.get_task("calculate_cutoff").python_callable

        monkeypatch.setitem(
            task.__globals__,
            "get_current_context",
            lambda: {
                "params": {
                    "cleanup_window": 30,
                    "max_days": 90,
                },
            },
        )

        before = datetime.now(timezone.utc)
        result = task()
        after = datetime.now(timezone.utc)

        cutoff = datetime.fromisoformat(result["cutoff"])
        lookback = datetime.fromisoformat(result["lookback"])

        assert before - timedelta(days=30) <= cutoff <= after - timedelta(days=30)
        assert before - timedelta(days=90) <= lookback <= after - timedelta(days=90)

    def test_calculate_cutoff_rejects_invalid_max_days(self, monkeypatch):
        """Reject a maximum lookback shorter than the cleanup window."""
        task = DAG.get_task("calculate_cutoff").python_callable

        monkeypatch.setitem(
            task.__globals__,
            "get_current_context",
            lambda: {
                "params": {
                    "cleanup_window": 30,
                    "max_days": 20,
                },
            },
        )

        with pytest.raises(ValueError, match="max_days must be greater"):
            task()

    def test_find_eligible_runs(self, monkeypatch):
        """Return the IDs of completed runs eligible for cleanup."""
        task = DAG.get_task("find_eligible_runs").python_callable

        runs = ["run_1", "run_2"]
        find_cleanup_runs = Mock(return_value=runs)

        monkeypatch.setitem(
            task.__globals__,
            "find_cleanup_runs",
            find_cleanup_runs,
        )

        dates = {
            "cutoff": "2026-09-14T12:00:00+00:00",
            "lookback": "2026-07-16T12:00:00+00:00",
        }

        result = task(dates)

        assert result == runs

        find_cleanup_runs.assert_called_once_with(
            cutoff=datetime.fromisoformat(dates["cutoff"]),
            lookback=datetime.fromisoformat(dates["lookback"]),
        )


@pytest.fixture
def planned_cleanup(tmp_path, monkeypatch):
    """Prepare a terminal parent and its dispatched child on scratch."""
    parent = tmp_path / "run-1"
    write_batches(parent, ["/source/doc-1"], 1, {})
    batch = next(batch_directories(parent))
    (batch / DISPATCH).write_text("{}", encoding="utf-8")
    task = DAG.get_task("remove_run_directories").python_callable
    session = MagicMock()
    response = session.get.return_value
    response.status_code = 200
    response.json.side_effect = [{"state": "failed"}, {"state": "failed"}]
    context = {"params": {"dry_run": False}}
    monkeypatch.setenv("AIRFLOW_VAR_PDF_CREATION_SCRATCH_BASE", str(tmp_path))
    monkeypatch.setitem(task.__globals__, "get_current_context", lambda: context)
    monkeypatch.setitem(task.__globals__, "get_api_session", lambda: ("http://airflow", session))
    return task, parent, batch, session, context


def test_cleanup_removes_finished_runs(planned_cleanup):
    """Remove the parent tree after all work has ended."""
    task, parent, _, _, _ = planned_cleanup
    task([parent.name])
    assert not parent.exists()


def test_cleanup_retains_running_child(planned_cleanup):
    """Protect scratch even if the parent ended before the child."""
    task, parent, _, session, _ = planned_cleanup
    session.get.return_value.json.side_effect = [{"state": "failed"}, {"state": "running"}]
    task([parent.name])
    assert parent.is_dir()


def test_cleanup_waits_for_outstanding_ocr(planned_cleanup, monkeypatch):
    """Protect a batch with OCR work left running after Airflow timed out."""
    task, parent, batch, _, _ = planned_cleanup
    workspace = batch / "documents" / "doc-1"
    workspace.mkdir(parents=True)
    (workspace / OCR_JOB).write_text(
        json.dumps({"endpoint": "/jobs/job-1", "finished": False}), encoding="utf-8",
    )
    query = Mock()
    query.return_value.status_code = 200
    query.return_value.json.return_value = {"status": "STARTED"}
    monkeypatch.setattr(HttpHook, "run", query)

    task([parent.name])
    assert parent.is_dir()
    query.assert_called_once()


def test_cleanup_dry_run_preserves_completed_scratch(planned_cleanup):
    """Keep eligible scratch when dry run is selected."""
    task, parent, _, _, context = planned_cleanup
    context["params"]["dry_run"] = True
    task([parent.name])
    assert parent.is_dir()
