"""Test the pdf_creation DAG."""

import hashlib
from copy import copy
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from airflow.sdk.exceptions import AirflowFailException, AirflowSkipException

from mokelumne.dags.pdf_creation import DOCUMENT_PROCESSING_TASK_IDS, record_document_failure
from test.util.dag_helper import get_dag


DAG = get_dag("pdf_creation")
check_ocr_job_status = DAG.get_task("process_document.check_job_status").python_callable
validate_pdf = DAG.get_task("process_document.validate_pdf").python_callable
publish_pdf = DAG.get_task("process_document.publish_pdf").python_callable
check_for_errors = DAG.get_task("check_for_errors").python_callable
cleanup_run = DAG.get_task("cleanup_run").python_callable


class TestPDFCreationDag:
    """Tests for the pdf_creation DAG."""

    def test_dag_tags(self):
        """Verify the PDF creation DAG has the expected tags."""
        assert set(DAG.tags) == {"dlp", "pdf", "creation"}

    def test_validate_inputs_task_exists(self):
        """Ensure validate_inputs task exists."""
        assert DAG.get_task("validate_inputs")

    def test_discover_documents_task_exists(self):
        """Ensure discover_documents task exists."""
        assert DAG.get_task("discover_documents")

    def test_expected_params_exist(self):
        """Ensure expected DAG parameters exist."""
        assert "source_volume" in DAG.params
        assert "source_subdirectory" in DAG.params
        assert "destination_volume" in DAG.params
        assert "destination_subdirectory" in DAG.params
        assert "language" in DAG.params
        assert "timeout_scaling_factor" in DAG.params
        assert DAG.params["timeout_scaling_factor"] == 1.5
        assert "queue_wait_budget_seconds" in DAG.params
        assert DAG.params["queue_wait_budget_seconds"] == 600
        assert "max_poll_interval" not in DAG.params
        assert "max_total_poll_time" not in DAG.params
        assert "max_resolution" in DAG.params
        assert DAG.params["batch_size"] == 25

    def test_submission_polling_and_publication_order(self):
        """Submit prepared requests, poll their jobs, then publish completed PDFs."""
        assert {"process_document.prepare_images", "process_document.determine_language"} <= (
            DAG.get_task("process_document.submit_ocr_job").upstream_task_ids
        )
        assert "process_document.submit_ocr_job" in DAG.get_task(
            "process_document.await_job_completion"
        ).upstream_task_ids
        assert "process_document.await_job_completion" in DAG.get_task(
            "process_document.check_job_status"
        ).upstream_task_ids
        assert "process_document.check_job_status" in DAG.get_task(
            "process_document.validate_pdf"
        ).upstream_task_ids
        assert "process_document.validate_pdf" in DAG.get_task(
            "process_document.publish_pdf"
        ).upstream_task_ids

    def test_final_destination_uses_volume_and_subdirectory(self):
        """Use the assembled destination for checks, publication, and reporting."""
        destination = DAG.get_task("validate_inputs").op_kwargs["destination"]
        assert destination.operator.op_kwargs == {
            "volume": "{{ params.destination_volume }}",
            "subdirectory": "{{ params.destination_subdirectory }}",
        }
        for task_id in (
            "discover_documents",
            "process_document.check_if_processed",
            "process_document.publish_pdf",
            "generate_summary",
        ):
            assert DAG.get_task(task_id).op_kwargs["destination"] == destination

    def test_ocr_submission_uses_prepared_file_list(self):
        """Let Quiabo derive its output path from the prepared file list."""
        submission = DAG.get_task("process_document.submit_ocr_job")
        images = DAG.get_task("process_document.prepare_images")
        workspace = DAG.get_task("process_document.prepare_workspace")

        assert submission.file_list_path.operator is images
        assert "destination" not in submission.template_fields
        assert images.op_kwargs["workspace_path"].operator is workspace
        assert "process_document.check_if_processed" in workspace.upstream_task_ids

    def test_documents_are_processed_in_a_mapped_group(self):
        """Map the document-processing group over the current loop batch."""
        loop = DAG.task_group.children["process_batch"]
        group = loop.children["process_document"]
        assert {task.task_id for task in group.iter_mapped_dependencies()} == {
            "read_batch",
        }
        assert loop.max_iterations == 10_000
        assert "discover_documents" in DAG.get_task("read_batch").upstream_task_ids
        assert "process_document.return_document_status" in DAG.get_task("finish_batch").upstream_task_ids
        assert DAG.get_task("manifest_complete").upstream_task_ids == {"finish_batch"}
        assert "prepare_run_directory" in DAG.get_task("discover_documents").upstream_task_ids
        assert "validate_inputs" in DAG.get_task("prepare_run_directory").upstream_task_ids

    def test_document_status_waits_until_processing_is_terminal(self):
        """Wait through retries before collecting status, while allowing skipped documents."""
        completion = DAG.get_task("process_document.wait_for_document_completion")
        assert completion.trigger_rule == "none_failed"
        assert {
            "process_document.determine_language",
            "process_document.prepare_images",
            "process_document.publish_pdf",
        } <= completion.upstream_task_ids
        assert "read_batch" in completion.upstream_task_ids
        status = DAG.get_task("process_document.return_document_status")
        assert status.trigger_rule == "all_done"
        assert completion.task_id in status.upstream_task_ids

    def test_processing_tasks_capture_failure_details(self):
        """Attach the failure callback to every mapped document-processing task."""
        for task_id in DOCUMENT_PROCESSING_TASK_IDS:
            callbacks = DAG.get_task(
                f"process_document.{task_id}"
            ).on_failure_callback
            assert callbacks
            assert any(
                callback.__name__ == record_document_failure.__name__
                for callback in callbacks
            )

    def test_record_document_failure_saves_exception_and_log_url(self):
        """Save concise exception details and the failed task's Airflow log URL."""
        ti = Mock(
            task_id="process_document.await_job_completion",
            log_url="https://airflow.example/task-log",
        )

        record_document_failure({
            "ti": ti,
            "exception": TimeoutError("sensor\n timed out"),
        })

        ti.xcom_push.assert_called_once_with(
            key="failure_details",
            value={
                "task_id": "process_document.await_job_completion",
                "exception": "TimeoutError: sensor timed out",
                "log_url": "https://airflow.example/task-log",
            },
        )

    def test_prepare_run_directory(self, monkeypatch, tmp_path):
        """Create and return the scratch directory for the supplied run ID."""
        task = DAG.get_task("prepare_run_directory").python_callable
        monkeypatch.setenv("AIRFLOW_VAR_PDF_CREATION_SCRATCH_BASE", str(tmp_path))

        result = task(run_id="test_run")

        assert result == str(tmp_path / "test_run")
        assert (tmp_path / "test_run").is_dir()

    def test_cleanup_run_removes_validated_run_directory(
        self, monkeypatch, tmp_path
    ):
        """Remove the directory after validating it against the scratch base."""
        scratch_base = tmp_path / "scratch"
        scratch_base.mkdir()
        run_directory = scratch_base / "run-1"
        run_directory.mkdir()
        (run_directory / "page.tif").write_text("test data")

        variable = Mock()
        variable.get.return_value = str(scratch_base)
        monkeypatch.setitem(cleanup_run.__globals__, "Variable", variable)

        cleanup_run(str(run_directory), "run-1")

        variable.get.assert_called_once_with("pdf_creation_scratch_base")
        assert not run_directory.exists()

    @pytest.mark.parametrize("cleanup_after_successful_run", [True, False])
    def test_cleanup_run_condition(self, cleanup_after_successful_run):
        """Allow cleanup when enabled and skip it when disabled."""
        cleanup_task = DAG.get_task("cleanup_run")
        pre_execute_hook = cleanup_task._pre_execute_hook
        assert pre_execute_hook is not None
        context = {"params": {"cleanup_after_successful_run": cleanup_after_successful_run}}

        if cleanup_after_successful_run:
            pre_execute_hook(context)
        else:
            with pytest.raises(AirflowSkipException, match="Skipping cleanup"):
                pre_execute_hook(context)

    def test_cleanup_run_skips_already_removed_directory(
        self, monkeypatch, tmp_path
    ):
        """Do not attempt removal when validation finds no run directory."""
        scratch_base = tmp_path / "scratch"
        scratch_base.mkdir()
        run_directory = scratch_base / "run-1"

        variable = Mock()
        variable.get.return_value = str(scratch_base)
        monkeypatch.setitem(cleanup_run.__globals__, "Variable", variable)
        remove_directory = Mock()
        monkeypatch.setitem(
            cleanup_run.__globals__, "remove_run_directory", remove_directory
        )

        cleanup_run(str(run_directory), "run-1")

        remove_directory.assert_not_called()

    def test_cleanup_run_rejects_directory_outside_scratch_base(
        self, monkeypatch, tmp_path
    ):
        """Reject an outside directory and leave it untouched."""
        scratch_base = tmp_path / "scratch"
        scratch_base.mkdir()
        outside_directory = tmp_path / "run-1"
        outside_directory.mkdir()

        variable = Mock()
        variable.get.return_value = str(scratch_base)
        monkeypatch.setitem(cleanup_run.__globals__, "Variable", variable)
        remove_directory = Mock()
        monkeypatch.setitem(
            cleanup_run.__globals__, "remove_run_directory", remove_directory
        )

        with pytest.raises(ValueError, match="Unexpected scratch directory"):
            cleanup_run(str(outside_directory), "run-1")

        remove_directory.assert_not_called()
        assert outside_directory.is_dir()

    def test_cleanup_run_follows_success_check(self):
        """Run cleanup only after the final error check succeeds."""
        cleanup_task = DAG.get_task("cleanup_run")

        assert cleanup_task.upstream_task_ids == {
            "check_for_errors",
            "prepare_run_directory",
        }
        assert cleanup_task.trigger_rule == "all_success"

    @pytest.mark.parametrize("status", ["FAILURE", "REVOKED"])
    def test_check_job_status_rejects_unsuccessful_jobs(self, status):
        """Record failed OCR jobs and fail without trying to publish them."""
        document = {"source": "/src/document", "output": "document.pdf"}
        ti = Mock()

        error = f"Job 'job-123' {status}: Tesseract failed"
        with pytest.raises(AirflowFailException, match=error):
            check_ocr_job_status(
                document,
                {"id": "job-123", "status": status, "result": "Tesseract failed"},
                ti,
            )

        assert ti.xcom_push.call_args.kwargs["value"]["status"] == "OCR_JOB_FAILED"
        assert ti.xcom_push.call_args.kwargs["value"]["error"] == error

    def test_successful_job_is_validated_and_published(self, tmp_path):
        """Validate and publish an actual PDF file, recording its publication path."""
        output_path = tmp_path / "output.pdf"
        output_path.write_bytes(b"%PDF-1.4\n%%EOF\n")
        destination = tmp_path / "published"
        destination.mkdir()
        document = {"source": "/src/document", "output": "output.pdf"}
        job = {
            "id": "job-123", "status": "SUCCESS",
            "result": {
                "output_path": str(output_path),
                "sha256": hashlib.sha256(output_path.read_bytes()).hexdigest(),
            },
            "date_done": "2026-10-08T12:00:00",
        }
        ti = Mock()

        successful_job = check_ocr_job_status(document, job, ti)
        validated_job = validate_pdf(document, successful_job, ti)
        assert publish_pdf(document, validated_job, str(destination), ti) == document

        assert (destination / "output.pdf").read_bytes() == b"%PDF-1.4\n%%EOF\n"
        ti.xcom_push.assert_called_once_with(
            key="document_status",
            value={
                "document": document, "job_id": "job-123", "status": "PUBLISHED",
                "output_path": str(destination / "output.pdf"),
                "date_done": "2026-10-08T12:00:00", "error": None,
            },
        )

    def test_validate_pdf_reports_invalid_pdf(self, tmp_path):
        """Reject a checksum mismatch without publishing the PDF."""
        output = tmp_path / "output.pdf"
        output.write_bytes(b"%PDF-1.4\n%%EOF\n")
        destination = tmp_path / "published"
        destination.mkdir()
        job = {
            "id": "job-123", "status": "SUCCESS",
            "result": {"output_path": str(output), "sha256": "wrong-checksum"},
        }
        ti = Mock()

        with pytest.raises(AirflowFailException, match="hash mismatch"):
            validate_pdf(
                {"source": "/src/a", "output": "output.pdf"},
                job | {"date_done": "2026-10-08T12:00:00"},
                ti,
            )

        assert list(destination.iterdir()) == []
        assert ti.xcom_push.call_args.kwargs["value"]["status"] == "PDF_VALIDATION_FAILED"

    def test_publish_pdf_reports_publication_error(self, monkeypatch, tmp_path):
        """Record publication errors before failing the task."""
        monkeypatch.setattr(
            "mokelumne.util.pdf_utils.publish_pdf",
            Mock(side_effect=OSError("destination unavailable")),
        )
        ti = Mock()
        job = {
            "id": "job-123", "status": "SUCCESS",
            "result": {"output_path": str(tmp_path / "output.pdf"), "sha256": "abc123"},
        }

        with pytest.raises(AirflowFailException, match="destination unavailable"):
            publish_pdf(
                {"source": "/src/a", "output": "output.pdf"},
                job | {"date_done": "2026-10-08T12:00:00"},
                str(tmp_path),
                ti,
            )

        status = ti.xcom_push.call_args.kwargs["value"]
        assert status["status"] == "PUBLISH_FAILED"
        assert status["error"] == "destination unavailable"

    def test_check_for_errors_succeeds_when_report_has_no_failures(self):
        """Accept a completed run whose report counts only publications and skips."""
        assert check_for_errors(0) is None

    def test_check_for_errors_fails_when_report_has_failures(self):
        """Fail and direct users to the written report for document details."""
        with pytest.raises(AirflowFailException, match=r"2 document\(s\) failed to publish"):
            check_for_errors(2)

    def test_summary_follows_document_statuses(self):
        """Write the summary after a failed loop and preserve the failed run state."""
        summary = DAG.get_task("generate_summary")
        assert summary.trigger_rule == "all_done"
        assert "manifest_complete" in summary.upstream_task_ids
        error_check = DAG.get_task("check_for_errors")
        assert error_check.trigger_rule == "all_success"
        assert {"generate_summary", "manifest_complete"} <= error_check.upstream_task_ids

    @pytest.mark.parametrize(
        "prefiltered",
        [pytest.param(False, id="mapped-skip"), pytest.param(True, id="discovery-skip")],
    )
    def test_generate_summary_writes_index_html(self, monkeypatch, tmp_path, prefiltered):
        """Render published and failed document statuses to the run's index page."""
        generate_summary = DAG.get_task("generate_summary").python_callable
        monkeypatch.setitem(
            generate_summary.__globals__, "static_files_run_dir",
            lambda dag_id, run_id: tmp_path,
        )
        manifest = tmp_path / "manifest.txt"
        manifest.write_text("a\nb\nc\nd\n", encoding="utf-8")
        snapshot = {"path": str(manifest), "document_count": 4}
        document_results = [
            {
                "document": {"source": "/src/b", "output": "b.pdf"},
                "job_id": "job-2", "status": "PROCESSING_FAILED",
                "output_path": None, "date_done": None, "error": "boom",
                "language": None,
                "failure_details": [{
                    "task_id": "process_document.await_job_completion",
                    "exception": "AirflowSensorTimeout: OCR polling expired",
                    "log_url": "https://airflow.example.test/task-log",
                }],
            },
            {
                "document": {"source": "/src/a", "output": "a.pdf"},
                "job_id": "job-1", "status": "PUBLISHED", "output_path": "/dest/a.pdf",
                "date_done": "2026-11-04T00:00:00+00:00", "error": None,
                "language": "eng+fra",
            },
            {
                "document": {"source": "/src/c", "output": "c.pdf"},
                "job_id": None, "status": "PDF_ALREADY_EXISTS", "output_path": "/dest/c.pdf",
                "date_done": None, "error": None, "language": None,
            },
        ]
        if prefiltered:
            pending = tmp_path / "pending.txt"
            pending.write_text("a\nb\nd\n", encoding="utf-8")
            snapshot.update(pending_path=str(pending), pending_count=3)
            document_results.pop()

        failures = generate_summary(
            document_results,
            submitted_jobs=[
                {
                    "document": {"source": "/src/d"},
                    "job_id": "job-4",
                },
            ],
            manifest=snapshot,
            source="/src", destination="/dest", language="eng", dag_id="pdf_creation", run_id="run-1",
        )

        html = (tmp_path / "index.html").read_text(encoding="utf-8")
        assert failures == 2
        assert "4 total: 1 published, 1 skipped, 2 failed" in html
        assert "/dest/c.pdf" in html
        assert "boom" in html
        assert "process_document.await_job_completion" in html
        assert "AirflowSensorTimeout: OCR polling expired" in html
        assert 'href="https://airflow.example.test/task-log"' in html
        assert "/src/d" in html
        assert "job-4" in html
        assert "Processing failed without a final status" in html
        assert html.index("/src/b") < html.index("/src/d")


def test_map_index_uses_document_directory_name() -> None:
    """Label mapped documents with the source directory name rather than its full path."""
    document = {
        "source": "/opt/airflow/test/fixtures/pdf_creation/inputs/tesseract-failure",
        "output": "tesseract-failure.pdf",
    }
    named_tasks = [
        task for task in DAG.tasks
        if "op_kwargs" in task.template_fields and task.map_index_template is not None
    ]
    assert named_tasks
    for task in named_tasks:
        assert "document" in task.op_kwargs
        rendered_task = copy(task)
        rendered_task.op_kwargs = task.op_kwargs | {"document": document}
        assert rendered_task.render_template(
            task.map_index_template, {"task": rendered_task},
        ) == "tesseract-failure"


@pytest.mark.parametrize("task_id", [
    "process_document.submit_ocr_job",
    "process_document.await_job_completion",
])
def test_http_task_map_index_uses_document_directory_name(task_id: str) -> None:
    """Label HTTP submission and polling with the same document directory name."""
    task = copy(DAG.get_task(task_id))
    assert "document" in task.template_fields
    assert task.document is not None
    task.document = {
        "source": "/opt/airflow/test/fixtures/pdf_creation/inputs/tesseract-failure",
        "output": "tesseract-failure.pdf",
    }

    assert task.render_template(task.map_index_template, {"task": task}) == "tesseract-failure"


def test_discovery_reuses_manifest_only_within_the_run(tmp_path: Path) -> None:
    """Reuse both snapshots on retries and rediscover source and output files in a fresh run."""
    source = tmp_path / "source"
    source.mkdir()
    for name in ("third", "first"):
        document = source / name
        document.mkdir()
        (document / "page.tif").touch()
    first_run, next_run = tmp_path / "first_run", tmp_path / "next_run"
    first_run.mkdir()
    next_run.mkdir()
    destination = tmp_path / "destination"
    destination.mkdir()
    (destination / "third.pdf").touch()
    discover = DAG.get_task("discover_documents").python_callable

    initial = discover(str(source), str(destination), str(first_run), 2)
    new_document = source / "second"
    new_document.mkdir()
    (new_document / "page.tif").touch()
    (destination / "first.pdf").touch()

    assert discover(str(source), str(destination), str(first_run), 2) == initial
    assert initial["document_count"] == 2
    assert initial["pending_count"] == 1
    assert Path(initial["path"]) == first_run / "manifest.txt"
    assert Path(initial["path"]).read_text(encoding="utf-8") == "first\nthird\n"
    assert Path(initial["pending_path"]) == first_run / "pending.txt"
    assert Path(initial["pending_path"]).read_text(encoding="utf-8") == "first\n"
    new_manifest = discover(str(source), str(destination), str(next_run), 2)
    assert new_manifest["document_count"] == 3
    assert new_manifest["pending_count"] == 1
    assert Path(new_manifest["path"]).read_text(encoding="utf-8") == "first\nsecond\nthird\n"
    assert Path(new_manifest["pending_path"]).read_text(encoding="utf-8") == "second\n"


def test_read_batch_maps_only_pending_documents(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Apply the iteration limit and batch cursor to the ordered pending documents."""
    source, destination = tmp_path / "source", tmp_path / "destination"
    destination.mkdir()
    for name in ("fourth", "third", "second", "first"):
        document = source / name
        document.mkdir(parents=True)
        (document / "page.tif").touch()
    (destination / "first.pdf").touch()
    (destination / "third.pdf").touch()
    (destination / "second.pdf").mkdir()

    discover = DAG.get_task("discover_documents").python_callable
    monkeypatch.setitem(discover.__globals__, "MAX_BATCH_ITERATIONS", 2)
    manifest = discover(str(source), str(destination), str(tmp_path), 1)
    assert manifest["document_count"] == 4
    assert manifest["pending_count"] == 2

    read_batch = DAG.get_task("read_batch").python_callable
    ti = Mock()
    first = read_batch(manifest, str(source), 1, ti, loop=SimpleNamespace(index=1))
    cursor = ti.xcom_push.call_args.kwargs["value"]
    assert first == [{"source": str(source / "fourth"), "output": "fourth.pdf"}]
    assert not cursor["at_end"]

    last = read_batch(manifest, str(source), 1, ti, loop=SimpleNamespace(index=2, previous=cursor))
    assert last == [{"source": str(source / "second"), "output": "second.pdf"}]
    assert ti.xcom_push.call_args.kwargs["value"]["at_end"]


def test_all_published_finishes_with_no_mapped_documents(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Stop on an empty batch without contacting OCR and report all documents as skipped."""
    source, destination = tmp_path / "source", tmp_path / "destination"
    document = source / "existing"
    document.mkdir(parents=True)
    (document / "page.tif").touch()
    destination.mkdir()
    (destination / "existing.pdf").touch()

    discover = DAG.get_task("discover_documents").python_callable
    manifest = discover(str(source), str(destination), str(tmp_path), 25)
    assert manifest["pending_count"] == 0

    lookup = Mock()
    monkeypatch.setattr("mokelumne.util.pdf_utils.get_ocr_languages", lookup)
    fetch = DAG.get_task("fetch_ocr_languages").python_callable
    assert fetch(manifest, str(source), str(destination)) == []
    lookup.assert_not_called()

    read_batch = DAG.get_task("read_batch").python_callable
    ti = Mock()
    assert read_batch(manifest, str(source), 25, ti, loop=SimpleNamespace(index=1)) == []
    ti.xcom_push.assert_called_once_with(key="cursor", value={"next_offset": 0, "at_end": True})

    generate_summary = DAG.get_task("generate_summary").python_callable
    monkeypatch.setitem(
        generate_summary.__globals__, "static_files_run_dir",
        lambda dag_id, run_id: tmp_path,
    )
    failures = generate_summary(
        [], submitted_jobs=[], manifest=manifest, source=str(source), destination=str(destination),
        language="eng", dag_id="pdf_creation", run_id="run-1",
    )
    assert failures == 0
    assert "1 total: 0 published, 1 skipped, 0 failed" in (tmp_path / "index.html").read_text(
        encoding="utf-8",
    )


@pytest.mark.parametrize(
    ("map_limit", "dag_limit"),
    [pytest.param(2, 4, id="airflow-limit"), pytest.param(4, 2, id="dag-limit")],
)
def test_discovery_rejects_batches_over_either_limit(
    monkeypatch: pytest.MonkeyPatch, map_limit: int, dag_limit: int, tmp_path: Path,
) -> None:
    """Reject oversized batches before accessing the source directory."""
    discover = DAG.get_task("discover_documents").python_callable
    monkeypatch.setenv("AIRFLOW__CORE__MAX_MAP_LENGTH", str(map_limit))
    monkeypatch.setitem(discover.__globals__, "MAX_BATCH_SIZE", dag_limit)
    with pytest.raises(AirflowFailException, match="must be between 1 and 2"):
        discover(str(tmp_path / "source"), str(tmp_path / "destination"), str(tmp_path), 3)
