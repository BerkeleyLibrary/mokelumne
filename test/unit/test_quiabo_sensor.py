"""Test Quiabo job completion and runtime polling configuration."""

from datetime import datetime, timedelta, timezone
from unittest.mock import Mock

import pytest
from airflow.sdk import DAG
from airflow.sdk.exceptions import AirflowSensorTimeout

from mokelumne.util.pdf_utils import OcrJobSensor


check_job_status = OcrJobSensor.check_job_completion


class TestOcrJobSensor:
    """Recognize running and completed OCR jobs."""

    @pytest.mark.parametrize("status", ["PENDING", "STARTED"])
    def test_check_job_status_continues_polling(self, status):
        """Keep polling while a job is in a nonterminal state."""
        response = Mock()
        response.json.return_value = {"id": "job-123", "status": status}

        result = check_job_status(response)

        assert result.is_done is False
        assert result.xcom_value is None

    @pytest.mark.parametrize(
        "payload",
        [
            {
                "id": "job-123",
                "status": "SUCCESS",
                "result": {
                    "output_path": "/srv/test/output.pdf",
                    "sha256": "abc123",
                },
                "date_done": "2026-10-08T12:00:00",
            },
            {
                "id": "job-123",
                "status": "FAILURE",
                "result": "Tesseract failed",
                "traceback": "Traceback: Tesseract failed",
            },
            {"id": "job-123", "status": "REVOKED"},
        ],
        ids=["success", "failure", "revoked"],
    )
    def test_check_job_status_returns_terminal_payload(self, payload):
        """Return the response payload when a job reaches a terminal state."""
        response = Mock()
        response.json.return_value = payload

        result = check_job_status(response)

        assert result.is_done is True
        assert result.xcom_value == payload

    def test_check_job_status_rejects_unknown_status(self):
        """Reject statuses that Celery does not recognize."""
        response = Mock()
        response.json.return_value = {"status": "UNKNOWN"}

        with pytest.raises(ValueError, match="Unexpected job status: UNKNOWN"):
            check_job_status(response)



def test_polling_limits_are_templated() -> None:
    """Calculate the polling timeout from the rendered scaling factor."""
    sensor = OcrJobSensor(
        task_id="poll",
        job={
            "job_id": "job-123",
            "job_status": "jobs/job-123",
            "status": "PENDING",
            "estimated_completion_at": "2026-12-03T23:15:00+00:00",
            "estimated_processing_seconds": 120.0,
        },
        document={"source": "/src/document", "output": "document.pdf"},
        timeout_scaling_factor="{{ params.timeout_scaling_factor }}",
        queue_wait_budget_seconds="{{ params.queue_wait_budget_seconds }}",
        dag=DAG("test_polling", schedule=None, render_template_as_native_obj=True),
    )
    context = {
        "params": {
            "timeout_scaling_factor": 2.5,
            "queue_wait_budget_seconds": 600,
        },
    }

    sensor.render_template_fields(context)
    sensor.pre_execute(context)

    assert sensor.max_wait == timedelta(hours=1)
    assert sensor.timeout == 900.0
    assert sensor.mode == "reschedule"
    assert sensor.exponential_backoff is True
    assert sensor.endpoint == "jobs/job-123"

    # Simulate another execution following a reschedule.
    sensor.pre_execute(context)

    assert sensor.timeout == 900.0


def test_sensor_polls_until_job_finishes(monkeypatch) -> None:
    """Poll through a running job to its final payload using the HTTP transport."""
    completed = {"id": "job-123", "status": "SUCCESS", "result": {"output_path": "/out/a.pdf"}}
    pending_response = Mock(status_code=200)
    pending_response.json.return_value = {"id": "job-123", "status": "STARTED"}
    completed_response = Mock(status_code=200)
    completed_response.json.return_value = completed
    responses = iter([pending_response, completed_response])
    sent_requests = []

    def send_request(_session, request, **_kwargs):
        sent_requests.append(request)
        return next(responses)

    monkeypatch.setenv("AIRFLOW_CONN_QUIABO_DEFAULT", "http://quiabo.test")
    monkeypatch.setattr("requests.Session.send", send_request)
    sensor = OcrJobSensor(
        task_id="poll",
        job={
            "job_id": "job-123",
            "job_status": "jobs/job-123",
            "status": "PENDING",
            "estimated_completion_at": "2026-12-03T23:15:00+00:00",
            "estimated_processing_seconds": 120.0,
        },
        document={"source": "/src/document", "output": "document.pdf"},
    )

    sensor.pre_execute({})
    assert sensor.timeout == 780.0
    assert not sensor.poke({})
    result = sensor.poke({})

    assert result.is_done is True
    assert result.xcom_value == completed
    assert [request.url for request in sent_requests] == [
        "http://quiabo.test/jobs/job-123", "http://quiabo.test/jobs/job-123",
    ]

@pytest.mark.parametrize(
    ("started_at", "timeout_phase"),
    [
        ("2026-12-18T10:04:00+00:00", None),
        ("2026-12-18T10:06:00+00:00", "queue"),
        (None, "queue"),
        ("2026-12-18T10:00:00+00:00", "processing"),
    ],
)
def test_service_deadline_at_poll_time(monkeypatch, started_at, timeout_phase):
    """Use the reported worker start even when the poll happens after the queue deadline."""
    now = Mock(wraps=datetime)
    now.now.return_value = datetime(2026, 12, 18, 10, 6, tzinfo=timezone.utc)
    monkeypatch.setattr("mokelumne.util.pdf_utils.datetime", now)
    sensor = OcrJobSensor(task_id="poll", job={}, document={}, queue_wait_budget_seconds=300)
    response = Mock()
    response.json.return_value = {
        "status": "PENDING",
        "submitted_at": "2026-12-18T10:00:00+00:00",
        "started_at": started_at,
        "estimated_processing_seconds": 120,
    }
    if timeout_phase:
        with pytest.raises(AirflowSensorTimeout, match=timeout_phase):
            sensor.check_job_deadline(response)
    else:
        assert not sensor.check_job_deadline(response)

    response.json.return_value["status"] = "SUCCESS"
    assert sensor.check_job_deadline(response).is_done


def test_service_deadline_accepts_legacy_status():
    """Defer to the existing sensor timeout when service timing is missing."""
    sensor = OcrJobSensor(task_id="poll", job={}, document={})
    response = Mock()
    response.json.return_value = {"status": "PENDING"}
    assert not sensor.check_job_deadline(response)
