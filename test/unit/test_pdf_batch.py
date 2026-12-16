"""Test batching artifacts, retry behavior, and safe cleanup inputs."""

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from airflow.sdk.exceptions import AirflowFailException, AirflowSensorTimeout

from mokelumne.util import pdf_batch, pdf_batch_ocr, pdf_report, pdf_utils


@pytest.fixture(name="snapshot_settings")
def _snapshot_settings(tmp_path: Path) -> pdf_batch.Settings:
    """Use temporary assets, with names that sort differently from creation order."""
    source = tmp_path / "source"
    for name in ("third", "first", "second"):
        document = source / name
        document.mkdir(parents=True)
        (document / "page.tif").touch()
    destination = tmp_path / "destination"
    destination.mkdir()
    return {
        "source": str(source),
        "destination": str(destination),
        "language": "eng",
        "max_resolution": 200,
        "timeout_scaling_factor": 1.5,
        "max_total_poll_time": 172800,
        "batch_size": 2,
        "cleanup_after_successful_run": True,
    }


def test_manifests_written_when_needed_and_reused(snapshot_settings, tmp_path):
    """Freeze the inventory, including batch boundaries, before writing manifests."""
    run = tmp_path / "scratch"
    snapshot = pdf_batch.save_snapshot(run, snapshot_settings)
    assert pdf_batch.batch_count(snapshot) == 2
    assert not (run / "batches").exists()

    source = Path(snapshot_settings["source"])
    (source / "added").mkdir()
    (source / "added/page.jpg").touch()
    assert pdf_batch.save_snapshot(run, snapshot_settings | {"batch_size": 1}) == snapshot

    first = pdf_batch.prepare_manifest(run, 1, snapshot)
    manifest = run / "batches/00001/manifest.txt"
    assert manifest.read_text() == "first\nsecond\n"
    assert not (run / "batches/00002").exists()
    before = manifest.stat().st_ino
    assert pdf_batch.prepare_manifest(run, 1, snapshot) == first
    assert manifest.stat().st_ino == before
    assert [row["output"] for row in first] == ["first.pdf", "second.pdf"]

    assert pdf_batch.prepare_manifest(run, 2, snapshot) == [
        {"source": str(source / "third"), "output": "third.pdf"},
    ]


def test_manifest_changes_are_rejected(snapshot_settings, tmp_path):
    """An existing altered manifest cannot redirect the map or reorder its documents."""
    run = tmp_path / "scratch"
    snapshot = pdf_batch.save_snapshot(run, snapshot_settings)
    pdf_batch.prepare_manifest(run, 1, snapshot)
    manifest = run / "batches/00001/manifest.txt"
    manifest.write_text("second\n../elsewhere\n")
    with pytest.raises(ValueError, match="does not match"):
        pdf_batch.prepare_manifest(run, 1, snapshot)
    assert manifest.read_text() == "second\n../elsewhere\n"


def test_reject_symlink_and_volume_escape(snapshot_settings, tmp_path):
    """Reject root escapes and a source directory replaced by a symlink."""
    run = tmp_path / "scratch"
    snapshot = pdf_batch.save_snapshot(run, snapshot_settings)
    source = Path(snapshot_settings["source"])
    outside = tmp_path / "outside"
    outside.mkdir()
    (source / "first").rename(source / "renamed")
    (source / "first").symlink_to(outside, target_is_directory=True)
    with pytest.raises(ValueError, match="symlink"):
        pdf_batch.save_snapshot(tmp_path / "other-run", snapshot_settings)
    with pytest.raises(ValueError, match="symlink"):
        pdf_batch.prepare_manifest(run, 1, snapshot)
    with pytest.raises(ValueError, match="Invalid volume"):
        pdf_batch.volume_directory(str(source), "../outside")
    with pytest.raises(ValueError, match="safe path component"):
        pdf_batch.scratch_directory(str(tmp_path), "../outside")


def test_partial_report_uses_active_iterations(snapshot_settings, tmp_path):
    """Distinguish failures from missing results and ignore superseded reports."""
    run = tmp_path / "scratch"
    snapshot = pdf_batch.save_snapshot(run, snapshot_settings | {"batch_size": 1})
    document = pdf_batch.work_item(snapshot_settings["source"], "first")
    success = pdf_batch.document_result(document, pdf_report.PUBLISHED, "")
    old = pdf_batch.write_batch_report(run, 1, "original-1", snapshot, [success])
    failed = pdf_batch.document_result(
        document, pdf_utils.DocumentStatus.ERROR_PROCESSING, "OCR failed",
    )
    current = pdf_batch.write_batch_report(run, 1, "rerun-1", snapshot, [failed])
    pdf_batch.write_batch_report(run, 3, "original-1", snapshot, [])

    assert old["report"] != current["report"]
    rows = list(pdf_batch.collect_results(run, snapshot, [1, 2], [current]))
    assert [row["status"] for row in rows] == [
        pdf_utils.DocumentStatus.ERROR_PROCESSING, pdf_report.UNKNOWN, pdf_report.NOT_STARTED,
    ]
    html = pdf_report.render_results_html("/source", "/destination", "eng", rows)
    assert "3 total: 0 published, 0 skipped, 1 failed, 1 unknown, 1 not started" in html
    assert "second" in html and "third" in html


def test_publication_keeps_existing_output(tmp_path):
    """Publish atomically and preserve an existing destination during retries."""
    source = tmp_path / "generated.pdf"
    source.write_bytes(b"original")
    output = tmp_path / "output.pdf"
    assert pdf_batch.publish_pdf(source, output)
    source.write_bytes(b"other")
    assert not pdf_batch.publish_pdf(source, output)
    assert output.read_bytes() == b"original"


@pytest.fixture(name="submission")
def _submission(tmp_path):
    """Construct a local submission with a disposable document workspace."""
    return pdf_batch_ocr.BatchSubmitOcrJobOperator(
        task_id="submit",
        document={"source": "/source/doc", "output": "doc.pdf"},
        language="eng",
        file_list_path=str(tmp_path / "filelist.txt"),
        available_languages=["eng"],
    )


def test_submission_receipt_reused(submission, monkeypatch, tmp_path):
    """Resuming a known job never makes another OCR submission."""
    submit_http = Mock(return_value={
        "job_id": "job-1", "job_status": "/jobs/job-1", "estimated_processing_seconds": 120.0,
    })
    monkeypatch.setattr(pdf_utils.SubmitOcrJobOperator, "_submit", submit_http)
    context = {
        "loop": SimpleNamespace(index=3),
        "ti": SimpleNamespace(dag_id="create_pdfs", run_id="run-1", task_id="submit", map_index=0),
    }
    job = submission.execute(context)
    assert submission.execute(context) == job
    assert submit_http.call_count == 1
    assert job == json.loads((tmp_path / "ocr-job.json").read_text())
    assert submission.request_kwargs["json"]["correlation_id"].endswith("/0/batch-3")


def test_uncertain_submission_protects_job_workspace(submission, monkeypatch, tmp_path):
    """A crashed submission remains unresolved and blocks both re-POST and cleanup."""
    work = tmp_path / "batches/00001/work/doc"
    work.mkdir(parents=True)
    submission.file_list_path = str(work / "filelist.txt")
    now = datetime.now(timezone.utc)
    pdf_batch.write_atomic(work / "ocr-job.json", json.dumps({"submitted_at": now.isoformat()}))
    submit_http = Mock()
    monkeypatch.setattr(pdf_utils.SubmitOcrJobOperator, "_submit", submit_http)
    with pytest.raises(AirflowFailException, match="Could not confirm"):
        submission.execute({})
    submit_http.assert_not_called()
    assert not pdf_batch_ocr.jobs_are_terminal(tmp_path)

    pdf_batch.write_atomic(
        work / "ocr-job.json", json.dumps({"job_id": "job-1", "terminal": True}), replace=True,
    )
    assert pdf_batch_ocr.jobs_are_terminal(tmp_path)


@pytest.mark.parametrize("elapsed, estimate, cap", [(65, 900.0, 60), (95, 60.0, 3600)])
def test_ocr_deadline_counts_from_submission(tmp_path, elapsed, estimate, cap):
    """Both the configured cap and scaled estimate include time before polling."""
    submitted = datetime.now(timezone.utc) - timedelta(seconds=elapsed)
    sensor = pdf_batch_ocr.BatchOcrJobSensor(
        task_id="poll",
        document={"source": "/source/doc", "output": "doc.pdf"},
        file_list_path=str(tmp_path / "filelist.txt"),
        job={"submitted_at": submitted.isoformat(), "estimated_processing_seconds": estimate},
        max_total_poll_time=cap,
        timeout_scaling_factor=1.5,
    )
    with pytest.raises(AirflowSensorTimeout, match="deadline expired"):
        sensor.poke({})


def test_retry_uses_result_already_accepted_before_deadline(tmp_path, monkeypatch):
    """A completed poll can be replayed after the deadline without contacting Quiabo."""
    submitted = datetime.now(timezone.utc) - timedelta(hours=49)
    job = {"submitted_at": submitted.isoformat(), "estimated_processing_seconds": 12.0}
    result = {"status": "FAILURE", "id": "job-1"}
    pdf_batch.write_atomic(
        tmp_path / "ocr-job.json",
        json.dumps(job | {"terminal": True, "terminal_result": result}),
    )
    poll = Mock(side_effect=AssertionError("Tried to re-poll a completed job"))
    monkeypatch.setattr(pdf_utils.OcrJobSensor, "poke", poll)
    sensor = pdf_batch_ocr.BatchOcrJobSensor(
        task_id="poll",
        document={"source": "/source/doc", "output": "doc.pdf"},
        file_list_path=str(tmp_path / "filelist.txt"),
        job=job,
        max_total_poll_time=172800,
    )
    assert sensor.poke({}).xcom_value == result
    poll.assert_not_called()
