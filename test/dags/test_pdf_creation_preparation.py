"""Test document preparation branches and dependencies in the PDF DAG."""

import json
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, call

import pytest
import pyvips
from airflow.sdk.exceptions import AirflowException, AirflowSkipException

from mokelumne.dags.pdf_creation import DOCUMENT_PROCESSING_TASK_IDS
from mokelumne.util.pdf_utils import OcrJobSensor, SubmitOcrJobOperator
from test.conftest import mock_ti
from test.util.dag_helper import get_dag


DAG = get_dag("pdf_creation")


def task_function(name: str):
    """Return a document-processing task's callable."""
    return DAG.get_task(f"process_document.{name}").python_callable


def test_prepare_and_submit_new_document(tmp_path: Path, monkeypatch) -> None:
    """Prepare a real source image and submit its job through the HTTP hook."""
    source = tmp_path / "document"
    source.mkdir()
    pyvips.Image.black(100, 100).tiffsave(str(source / "page.tif"))
    destination = tmp_path / "pdfs"
    destination.mkdir()
    document = {"source": str(source), "output": "document.pdf"}

    task_function("check_if_processed")(document, str(destination), Mock())
    workspace = task_function("prepare_workspace")(document, str(tmp_path / "run"))
    assert Path(workspace) == tmp_path / "run" / "document"
    file_list = task_function("prepare_images")(document, workspace, 200)

    payload = {
        "job_id": "job-123",
        "job_status": "jobs/job-123",
        "status": "PENDING",
        "estimated_completion_at": "2026-12-03T23:15:00+00:00",
    }
    responses = {
        ("GET", "http://quiabo.test/languages"): Mock(
            status_code=200, json=Mock(return_value={"languages": ["fra", "eng", "spa"]}),
        ),
        ("POST", "http://quiabo.test/jobs"): Mock(
            status_code=202, json=Mock(return_value=payload.copy()),
        ),
    }
    sent_requests = []

    def send_request(_session, request, **_kwargs):
        sent_requests.append(request)
        return responses[request.method, request.url]

    monkeypatch.setenv("AIRFLOW__API__INSTANCE_NAME", "test")
    monkeypatch.setenv("AIRFLOW_CONN_QUIABO_DEFAULT", "http://quiabo.test")
    monkeypatch.setattr("requests.Session.send", send_request)
    submitted_at = datetime(
        2026, 12, 3, 23, 13, 0, tzinfo=timezone.utc,
    )
    mock_datetime = Mock(wraps=datetime)
    mock_datetime.now.return_value = submitted_at
    monkeypatch.setattr(
        "mokelumne.util.pdf_utils.datetime", mock_datetime,
    )

    other_document = {"source": "/source/other", "output": "other.pdf"}
    manifest = tmp_path / "manifest.txt"
    manifest.write_text("document\nother\n", encoding="utf-8")
    available = DAG.get_task("fetch_ocr_languages").python_callable(
        {"path": str(manifest), "document_count": 2}, str(tmp_path), str(destination),
    )
    submit = SubmitOcrJobOperator(
        task_id="submit", document=document,
        language=task_function("determine_language")(document, "eng+fra"),
        file_list_path=file_list,
        available_languages=available,
    )
    rejected = SubmitOcrJobOperator(
        task_id="reject", document=other_document, language="eng+deu",
        file_list_path=file_list, available_languages=available,
    )

    ti = mock_ti(
        dag_id="pdf_creation", run_id="test_run",
        task_id="process_document.submit_ocr_job", map_index=1,
        loop=SimpleNamespace(index=2), try_number=3,
    )
    job = submit.execute({"ti": ti})
    assert job == {
        **payload,
        "document": document,
        "estimated_processing_seconds": 120.0,
    }

    with pytest.raises(AirflowException, match="unavailable in Quiabo: deu"):
        rejected.execute({})

    assert len(sent_requests) == 2
    assert sent_requests[0].method == "GET"
    assert sent_requests[0].url == "http://quiabo.test/languages"
    request = sent_requests[1]
    assert request.method == "POST"
    assert request.url == "http://quiabo.test/jobs"
    assert request.headers["Content-Type"] == "application/json"
    assert json.loads(request.body) == {
        "filelist": file_list,
        "languages": ["eng", "fra"],
        "correlation_id": "test/pdf_creation/test_run/process_document.submit_ocr_job/iteration-2/1/3",
    }

    image_path = Path(workspace) / "00000001.tif"
    assert Path(file_list).read_text(encoding="utf-8") == f"{image_path}\n"
    assert image_path.is_file()

    sensor = OcrJobSensor(
        task_id="poll",
        document=document,
        job=job,
    )
    sensor.pre_execute({})

    assert sensor.endpoint == "jobs/job-123"
    assert sensor.job["estimated_completion_at"] == payload["estimated_completion_at"]
    assert sensor.timeout == 780.0


def test_fetch_ocr_languages_skips_lookup_without_pending_documents(tmp_path: Path, monkeypatch) -> None:
    """Allow every mapped document to record its skip without contacting Quiabo."""
    lookup = Mock()
    monkeypatch.setattr("mokelumne.util.pdf_utils.get_ocr_languages", lookup)
    manifest = tmp_path / "manifest.txt"
    manifest.write_text("existing\n", encoding="utf-8")
    (tmp_path / "existing.pdf").touch()

    fetch = DAG.get_task("fetch_ocr_languages").python_callable
    assert fetch({"path": str(manifest), "document_count": 1}, str(tmp_path), str(tmp_path)) == []
    lookup.assert_not_called()


def test_existing_pdf_records_status_and_skips(tmp_path: Path) -> None:
    """Record the existing PDF's path before skipping its processing."""
    output = tmp_path / "document.pdf"
    output.write_bytes(b"existing PDF")
    document = {"source": "/source/document", "output": output.name}
    ti = Mock()

    with pytest.raises(AirflowSkipException, match="output PDF already exists"):
        task_function("check_if_processed")(document, str(tmp_path), ti)

    ti.xcom_push.assert_called_once_with(
        key="document_status",
        value={
            "document": document,
            "status": "PDF_ALREADY_EXISTS",
            "output_path": str(output),
            "job_id": None,
            "date_done": None,
            "error": None,
        },
    )


@pytest.mark.parametrize(
    "status, status_task, language",
    [
        pytest.param(
            "PUBLISHED", "publish_pdf", "eng+spa+fra+ita+deu",
            id="published-parameter-language",
        ),
        pytest.param(
            "PUBLISHED", "publish_pdf", "fra",
            id="published-alma-language",
        ),
        pytest.param(
            "PDF_VALIDATION_FAILED", "validate_pdf", "eng",
            id="validation-failed",
        ),
        pytest.param(
            "OCR_JOB_FAILED", "check_job_status", "spa",
            id="ocr-failed",
        ),
        pytest.param(
            "PUBLISH_FAILED", "publish_pdf", "eng",
            id="publish-failed",
        ),
        pytest.param(
            "PDF_ALREADY_EXISTS", "check_if_processed", None,
            id="skipped",
        ),
    ],
)
def test_return_document_status_recovers_status_and_language(
    status: str, status_task: str, language: str | None,
) -> None:
    """Retrieve the status and language for the same mapped document."""
    document = {"source": "/source/document", "output": "document.pdf"}
    recorded_status = {"document": document, "status": status}
    ti = Mock(map_index=2, task_id="process_document.return_document_status")

    task_ids = (
        "publish_pdf",
        "validate_pdf",
        "check_job_status",
        "check_if_processed",
    )
    failure_task_ids = DOCUMENT_PROCESSING_TASK_IDS

    ti.xcom_pull.side_effect = [
        *([None] * len(failure_task_ids)),
        *(
            recorded_status if task_id == status_task else None
            for task_id in task_ids[:task_ids.index(status_task) + 1]
        ),
        language,
    ]

    assert task_function("return_document_status")(document, ti) == {
        **recorded_status,
        "language": language,
        "failure_details": [],
    }

    assert ti.xcom_pull.call_args_list == [
        *(
            call(
                task_ids=f"process_document.{task_id}",
                key="failure_details",
                map_indexes=2,
            )
            for task_id in failure_task_ids
        ),
        *(
            call(
                task_ids=f"process_document.{task_id}",
                key="document_status",
                map_indexes=2,
            )
            for task_id in task_ids[:task_ids.index(status_task) + 1]
        ),
        call(
            task_ids="process_document.determine_language",
            key="return_value",
            map_indexes=2,
        ),
    ]


def test_return_document_status_without_recorded_status() -> None:
    """Leave missing statuses for run-level reconciliation."""
    document = {"source": "/source/document", "output": "document.pdf"}
    ti = Mock(map_index=2, task_id="process_document.return_document_status")
    ti.xcom_pull.return_value = None

    result = task_function("return_document_status")(document, ti)

    assert result is None


def test_return_document_status_includes_failure_details() -> None:
    """Reconcile a missing status with the task exception and log link."""
    document = {"source": "/source/document", "output": "document.pdf"}
    failure_detail = {
        "task_id": "process_document.await_job_completion",
        "exception": "AirflowSensorTimeout: Sensor timed out",
        "log_url": "https://airflow.example/task-log",
    }
    ti = Mock(map_index=2, task_id="process_document.return_document_status")

    def xcom_pull(*, task_ids, key, map_indexes):
        if key == "failure_details" and task_ids == "process_document.await_job_completion":
            return failure_detail
        if key == "return_value" and task_ids == "process_document.submit_ocr_job":
            return {"job_id": "job-123"}
        if key == "return_value" and task_ids == "process_document.determine_language":
            return "eng"
        return None

    ti.xcom_pull.side_effect = xcom_pull

    assert task_function("return_document_status")(document, ti) == {
        "document": document,
        "job_id": "job-123",
        "status": "PROCESSING_FAILED",
        "output_path": None,
        "date_done": None,
        "error": "One or more processing tasks failed; see failure details.",
        "language": "eng",
        "failure_details": [failure_detail],
    }


def test_return_document_status_attaches_failure_details_to_recorded_status() -> None:
    """Keep application status details alongside the failing task's log link."""
    document = {"source": "/source/document", "output": "document.pdf"}
    recorded_status = {
        "document": document,
        "job_id": "job-123",
        "status": "OCR_JOB_FAILED",
        "error": "Quiabo returned a failed OCR result",
    }
    failure_detail = {
        "task_id": "process_document.check_job_status",
        "exception": "AirflowFailException: OCR job failed",
        "log_url": "https://airflow.example/task-log",
    }
    ti = Mock(map_index=2, task_id="process_document.return_document_status")

    def xcom_pull(*, task_ids, key, map_indexes):
        if key == "document_status" and task_ids == "process_document.check_job_status":
            return recorded_status
        if key == "failure_details" and task_ids == "process_document.check_job_status":
            return failure_detail
        if key == "return_value" and task_ids == "process_document.determine_language":
            return "eng"
        return None

    ti.xcom_pull.side_effect = xcom_pull

    assert task_function("return_document_status")(document, ti) == {
        **recorded_status,
        "language": "eng",
        "failure_details": [failure_detail],
    }


def test_language_and_images_can_run_in_parallel() -> None:
    """Gate both branches on the skip check and join their results for submission."""
    check = DAG.get_task("process_document.check_if_processed")
    language = DAG.get_task("process_document.determine_language")
    images = DAG.get_task("process_document.prepare_images")
    request = DAG.get_task("process_document.submit_ocr_job")

    assert {"process_document.prepare_workspace", language.task_id} <= check.downstream_task_ids
    assert "process_document.prepare_workspace" in images.upstream_task_ids
    assert language.task_id not in images.get_flat_relative_ids(upstream=True)
    assert images.task_id not in language.get_flat_relative_ids(upstream=True)
    assert {language.task_id, images.task_id} <= request.upstream_task_ids
    lookup = DAG.get_task("fetch_ocr_languages")
    assert request.available_languages.operator is lookup
    assert "available_languages" in request.template_fields
    assert lookup.task_group is DAG.task_group
