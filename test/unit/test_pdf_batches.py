"""Check durable batch plans, dispatch recovery, and partial reports."""

import asyncio
import json
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock

import pytest
from airflow.sdk.exceptions import TaskDeferred
from requests import Timeout

from mokelumne.util import pdf_batch_dispatch, pdf_report
from mokelumne.util.pdf_batch_files import (
    DISPATCH, MANIFEST, RESULTS, batch_directories, read_batch, read_manifest, write_batches,
)


@pytest.fixture
def batch_plan(tmp_path):
    """Create a small, ordered batch plan."""
    parent = tmp_path / "parent"
    write_batches(parent, ["/source/first", "/source/second"], 1, {"language": "eng"})
    return parent, list(batch_directories(parent))


def test_plan_retry_preserves_existing_manifests(batch_plan):
    """Keep order and child membership when the source changes after discovery."""
    parent, batches = batch_plan
    write_batches(parent, ["/source/new"], 2, {"language": "eng"})
    assert [read_manifest(batch / MANIFEST) for batch in batches] == [
        ["/source/first"], ["/source/second"],
    ]


def test_manifest_rejects_symlink_to_outside_source(tmp_path):
    """Reject entries that would let the child process a directory outside the source."""
    source = tmp_path / "source"
    source.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    link = source / "document"
    link.symlink_to(outside)
    parent = tmp_path / "parent"
    write_batches(parent, [str(link)], 1, {})
    batch = next(batch_directories(parent))
    (batch / DISPATCH).touch()

    with pytest.raises(ValueError, match="Invalid document directory"):
        read_batch(batch, str(batch / MANIFEST), source, 10)


@pytest.fixture
def dispatcher(batch_plan, monkeypatch):
    """Build a batch task with a stubbed Airflow API session."""
    parent, _ = batch_plan
    session = MagicMock()
    monkeypatch.setattr(pdf_batch_dispatch, "get_api_session", lambda _: ("http://airflow", session))
    task = pdf_batch_dispatch.DispatchPdfBatches(task_id="dispatch", run_path=str(parent))
    return task, session


def test_dispatch_retry_attaches_after_lost_response(batch_plan, dispatcher):
    """Resume waiting when the previous POST succeeded but its response was lost."""
    _, batches = batch_plan
    task, session = dispatcher
    session.get.return_value.status_code = 404
    session.post.side_effect = Timeout

    with pytest.raises(Timeout):
        task.execute({})

    session.get.return_value.status_code = 200
    session.get.return_value.json.return_value = {"state": "running"}
    with pytest.raises(TaskDeferred) as waiting:
        task.execute({})

    assert waiting.value.trigger.run_id == batches[0].name
    assert session.post.call_count == 1
    assert session.post.call_args.kwargs["json"]["dag_run_id"] == batches[0].name


def test_failed_batch_allows_next_dispatch(batch_plan, dispatcher):
    """Record failure and create the next child using its own run ID."""
    _, batches = batch_plan
    task, session = dispatcher
    session.get.return_value.status_code = 404
    with pytest.raises(TaskDeferred):
        task.execute({})

    with pytest.raises(TaskDeferred) as waiting:
        task.execute_complete({}, {"status": "failed"}, batch_number=1)

    assert waiting.value.trigger.run_id == batches[1].name
    assert json.loads((batches[0] / DISPATCH).read_text(encoding="utf-8"))["state"] == "failed"
    assert session.post.call_args.kwargs["json"]["dag_run_id"] == batches[1].name


def test_exhausted_wait_leaves_later_batches_undispatched(batch_plan, dispatcher):
    """Conserve the original deadline while collecting a partial report."""
    parent, batches = batch_plan
    task, session = dispatcher
    deadline = datetime.now(timezone.utc) - timedelta(minutes=1)
    (batches[0] / DISPATCH).write_text(
        json.dumps({"state": None, "deadline": deadline.isoformat()}), encoding="utf-8",
    )
    session.get.return_value.json.return_value = {"state": "queued"}

    task.execute_complete({}, {"status": "unconfirmed"}, batch_number=1)

    session.get.assert_not_called()
    session.post.assert_not_called()
    results, issues = pdf_report.collect_batch_results(parent)
    assert [row["status"] for row in results] == ["OUTCOME_UNKNOWN", "NOT_DISPATCHED"]
    assert [row["state"] for row in issues] == ["unconfirmed", "not dispatched"]


def test_report_matches_results_to_manifest(batch_plan):
    """Preserve known outcomes when other batches have missing reports."""
    parent, batches = batch_plan
    (batches[0] / DISPATCH).write_text('{"state":"success"}', encoding="utf-8")
    (batches[1] / DISPATCH).write_text('{"state":"failed"}', encoding="utf-8")
    (batches[0] / RESULTS).write_text(json.dumps([{
        "document": {"source": "/source/first"}, "status": "PUBLISHED",
        "job_id": "first", "output_path": "/dest/first.pdf", "date_done": None, "error": None,
    }]), encoding="utf-8")

    results, issues = pdf_report.collect_batch_results(parent)
    html = pdf_report.render_results_html("/source", "/dest", "eng", results, issues)

    assert "1 published, 0 skipped, 0 failed, 1 unresolved" in html
    assert "/source/second" in html
    assert batches[1].name in html


def test_trigger_reports_expired_wait(monkeypatch):
    """Send an event to the parent even if the deadline has already expired."""
    async def poll(_trigger):
        await asyncio.sleep(1)
        yield None

    monkeypatch.setattr(pdf_batch_dispatch.WorkflowTrigger, "run", poll)
    deadline = datetime.now(timezone.utc) - timedelta(minutes=1)
    trigger = pdf_batch_dispatch.PdfBatchWait("child-run-id", deadline.isoformat())

    async def wait():
        return [event.payload async for event in trigger.run()]

    # Playwright can already own the pytest thread's event loop in the full suite.
    with ThreadPoolExecutor(max_workers=1) as executor:
        assert executor.submit(asyncio.run, wait()).result() == [{"status": "unconfirmed"}]
