"""Test Quiabo operator payload construction and response validation."""

from datetime import datetime, timezone
from http import HTTPStatus
from io import BytesIO
from unittest.mock import Mock

import pytest
from airflow.exceptions import AirflowException
from airflow.providers.http.operators.http import HttpOperator
from requests import Response

from mokelumne.util.pdf_utils import SubmitOcrJobOperator, get_ocr_languages


@pytest.fixture
def operator() -> SubmitOcrJobOperator:
    """Configure a submission with ordinary document inputs."""
    return SubmitOcrJobOperator(
        task_id="submit", document={"source": "/src/a", "output": "a.pdf"},
        language="eng+fra", file_list_path="/run/filelist.txt", available_languages=["eng", "fra"],
    )


def test_request_payload(operator: SubmitOcrJobOperator) -> None:
    """Submit the file list and languages without an explicit output path."""
    assert operator.request_payload() == {
        "filelist": "/run/filelist.txt", "languages": ["eng", "fra"],
    }


def test_accepted_response_returns_job_payload(
    operator: SubmitOcrJobOperator,
) -> None:
    """Preserve the complete response from an accepted pending job."""
    response = Mock(status_code=202)
    payload = {
        "job_id": "job-123",
        "job_status": "jobs/job-123",
        "status": "PENDING",
        "estimated_completion_at": "2026-12-03T23:15:00+00:00",
    }
    response.json.return_value = payload

    assert operator.process_response({}, response) == payload


@pytest.mark.parametrize("status_code,payload", [
    (200, {
        "job_id": "job-123",
        "job_status": "jobs/job-123",
        "status": "PENDING",
        "estimated_completion_at": "2026-12-03T23:15:00+00:00",
    }),
    (202, {
        "job_status": "jobs/job-123",
        "status": "PENDING",
        "estimated_completion_at": "2026-12-03T23:15:00+00:00",
    }),
    (202, {
        "job_id": "job-123",
        "status": "PENDING",
        "estimated_completion_at": "2026-12-03T23:15:00+00:00",
    }),
    (202, {
        "job_id": "job-123",
        "job_status": "jobs/job-123",
        "status": "STARTED",
        "estimated_completion_at": "2026-12-03T23:15:00+00:00",
    }),
    (202, {
        "job_id": "job-123",
        "job_status": "jobs/job-123",
        "status": "PENDING",
    }),
    (202, {
        "job_id": "job-123",
        "job_status": "jobs/job-123",
        "status": "PENDING",
        "estimated_completion_at": 12345,
    }),
])
def test_invalid_response_is_rejected(operator, status_code, payload) -> None:
    """Reject HTTP or payload values outside Quiabo's submission contract."""
    response = Mock(status_code=status_code)
    response.json.return_value = payload

    with pytest.raises(AirflowException, match="invalid job submission response"):
        operator.process_response({}, response)


@pytest.mark.parametrize(
    ("status", "body", "message"),
    [
        pytest.param(
            HTTPStatus.OK, b'{"languages": ["eng", null]}', "invalid language list",
            id="non-string-language-code",
        ),
        pytest.param(
            HTTPStatus.OK, b'{"other": ["eng"]}', "invalid language list",
            id="missing-languages-field",
        ),
        pytest.param(HTTPStatus.OK, b'invalid json', "invalid language list", id="invalid-json"),
        pytest.param(
            HTTPStatus.SERVICE_UNAVAILABLE, b'{"error": "unavailable"}', "503",
            id="service-unavailable",
        ),
    ],
)
def test_invalid_language_lookup_is_rejected(
    monkeypatch, status: HTTPStatus, body: bytes, message: str,
) -> None:
    """Reject unsuccessful lookups and invalid response bodies."""
    response = Response()
    response.status_code = status
    response.raw = BytesIO(body)
    response.reason = status.phrase
    send = Mock(return_value=response)
    monkeypatch.setattr("requests.Session.send", send)
    monkeypatch.setenv("AIRFLOW_CONN_QUIABO_DEFAULT", "http://quiabo.test")

    with pytest.raises(AirflowException, match=message):
        get_ocr_languages()

    send.assert_called_once()
    request = send.call_args.args[0]
    assert (request.method, request.url) == ("GET", "http://quiabo.test/languages")


@pytest.mark.parametrize(
    ("available", "missing"),
    [
        pytest.param(["eng"], "deu, fra", id="missing-requested-languages"),
        pytest.param([], "deu, eng, fra", id="empty-language-list"),
    ],
)
def test_unavailable_languages_prevent_submission(
    monkeypatch, available: list[str], missing: str,
) -> None:
    """Fail before attempting a POST when the run's list lacks requested languages."""
    send = Mock()
    monkeypatch.setattr("requests.Session.send", send)
    submit = SubmitOcrJobOperator(
        task_id="submit", document={}, language="eng+fra+deu+fra",
        file_list_path="/work/images.txt", available_languages=available,
    )

    with pytest.raises(AirflowException, match=f"unavailable in Quiabo: {missing}"):
        submit.execute({"ti": Mock()})

    send.assert_not_called()
def test_execute_calculates_estimated_processing_seconds(
    operator: SubmitOcrJobOperator, monkeypatch,
) -> None:
    """Calculate the estimated processing duration at job submission."""
    submitted_at = datetime(
        2026, 12, 3, 23, 13, 0, tzinfo=timezone.utc,
    )

    mock_datetime = Mock(wraps=datetime)
    mock_datetime.now.return_value = submitted_at

    monkeypatch.setattr(
        "mokelumne.util.pdf_utils.datetime", mock_datetime,
    )
    monkeypatch.setattr(
        "mokelumne.util.pdf_utils.observability.task_instance_correlation_id",
        Mock(return_value="test-correlation-id"),
    )

    payload = {
        "job_id": "job-123",
        "job_status": "jobs/job-123",
        "status": "PENDING",
        "estimated_completion_at": "2026-12-03T23:15:00+00:00",
    }

    monkeypatch.setattr(
        HttpOperator, "execute", Mock(return_value=payload.copy()),
    )

    result = operator.execute({"ti": Mock()})

    assert result == {
        **payload,
        "document": operator.document,
        "estimated_processing_seconds": 120.0,
    }

@pytest.mark.parametrize("timestamp,error_message", [
    ("not-a-date", "invalid estimated completion timestamp"),
    ("2026-12-03T23:15:00", "estimated completion timestamp without a timezone"),
])
def test_execute_rejects_invalid_completion_timestamp(
    operator: SubmitOcrJobOperator, monkeypatch, timestamp, error_message,
) -> None:
    """Reject malformed or timezone-naive completion timestamps."""
    monkeypatch.setattr(
        "mokelumne.util.pdf_utils.observability.task_instance_correlation_id",
        Mock(return_value="test-correlation-id"),
    )

    payload = {
        "job_id": "job-123",
        "job_status": "jobs/job-123",
        "status": "PENDING",
        "estimated_completion_at": timestamp,
    }

    monkeypatch.setattr(
        HttpOperator, "execute", Mock(return_value=payload),
    )

    with pytest.raises(AirflowException, match=error_message):
        operator.execute({"ti": Mock()})
