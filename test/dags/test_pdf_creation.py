"""Test the pdf_creation DAG."""

import hashlib
from copy import copy
from unittest.mock import Mock

import pytest
from airflow.sdk.exceptions import AirflowFailException, AirflowSkipException

from test.util.dag_helper import get_dag


PARENT = get_dag("create_pdfs")
DAG = get_dag("_create_pdfs__process_batch")
check_ocr_job_status = DAG.get_task("process_document.check_job_status").python_callable
validate_pdf = DAG.get_task("process_document.validate_pdf").python_callable
publish_pdf = DAG.get_task("process_document.publish_pdf").python_callable
check_for_errors = PARENT.get_task("check_for_errors").python_callable
cleanup_run = PARENT.get_task("cleanup_run").python_callable


class TestPDFCreationDag:
    """Tests for the pdf_creation DAG."""

    def test_dag_tags(self):
        """Verify the PDF creation DAG has the expected tags."""
        assert set(DAG.tags) == {"dlp", "pdf", "creation"}

    def test_parent_graph_is_bounded(self):
        """Only the child maps work, and both Dags serialize their runs."""
        assert PARENT.max_active_runs == DAG.max_active_runs == 1
        assert {task.task_id for task in PARENT.tasks} == {
            "build_path", "build_path__1", "prepare_run_directory", "prepare_batches",
            "dispatch_batches", "generate_summary", "check_for_errors", "cleanup_run",
        }
        assert PARENT.get_task("generate_summary").trigger_rule == "all_done"
        assert "dispatch_batches" in PARENT.get_task("generate_summary").upstream_task_ids

    def test_expected_params_exist(self):
        """Ensure expected DAG parameters exist."""
        assert "source_volume" in DAG.params
        assert "source_subdirectory" in DAG.params
        assert "destination_volume" in DAG.params
        assert "destination_subdirectory" in DAG.params
        assert "language" in DAG.params
        assert "max_poll_interval" in DAG.params
        assert "max_total_poll_time" in DAG.params
        assert "max_resolution" in DAG.params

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
        destination = DAG.get_task("process_document.publish_pdf").op_kwargs["destination"]
        assert destination.operator.op_kwargs == {
            "volume": "{{ params.destination_volume }}",
            "subdirectory": "{{ params.destination_subdirectory }}",
        }
        assert DAG.get_task("process_document.check_if_processed").op_kwargs["destination"] == destination
        assert PARENT.get_task("generate_summary").op_args[3].operator.op_kwargs == destination.operator.op_kwargs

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
        """Map the document-processing group over discovery results."""
        group = DAG.task_group.children["process_document"]
        assert {task.task_id for task in group.iter_mapped_dependencies()} == {
            "read_manifest",
        }
        assert "batch_workspace" in DAG.get_task("read_manifest").upstream_task_ids

    def test_document_status_waits_for_publication_even_after_failure(self):
        """Collect each document's status after its processing tasks finish."""
        status = DAG.get_task("process_document.return_document_status")
        assert status.trigger_rule == "all_done"
        assert "process_document.publish_pdf" in status.upstream_task_ids

    def test_prepare_run_directory(self, monkeypatch, tmp_path):
        """Create and return the scratch directory for the supplied run ID."""
        task = PARENT.get_task("prepare_run_directory").python_callable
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

        (run_directory / "batches").mkdir()
        (run_directory / "batches/count").write_text("0")
        monkeypatch.setitem(cleanup_run.__globals__, "get_current_context",
                            lambda: {"ti": Mock(get_dr_count=Mock(return_value=0))})
        cleanup_run(str(run_directory), "run-1")

        variable.get.assert_called_once_with("pdf_creation_scratch_base")
        assert not run_directory.exists()

    @pytest.mark.parametrize("cleanup_after_successful_run", [True, False])
    def test_cleanup_run_condition(self, cleanup_after_successful_run):
        """Allow cleanup when enabled and skip it when disabled."""
        cleanup_task = PARENT.get_task("cleanup_run")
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
        cleanup_task = PARENT.get_task("cleanup_run")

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

    def test_failed_summary_marks_parent_failed(self):
        """Fail the parent when its published summary identifies unresolved work."""
        with pytest.raises(AirflowFailException, match="Files report"):
            check_for_errors(False)

    def test_summary_follows_document_statuses(self):
        """Write the child report before aggregating outcomes in the parent."""
        assert "process_document.return_document_status" in (
            DAG.get_task("write_batch_report").upstream_task_ids
        )
        assert "generate_summary" in PARENT.get_task("check_for_errors").upstream_task_ids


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
