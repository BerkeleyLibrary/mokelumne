"""Test Quiabo operator payload construction and response validation."""

from http import HTTPStatus
from io import BytesIO
from unittest.mock import Mock

import pytest
from airflow.exceptions import AirflowException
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


def test_accepted_response_returns_polling_endpoint(operator: SubmitOcrJobOperator) -> None:
    """Extract the polling endpoint from an accepted pending job."""
    response = Mock(status_code=202)
    response.json.return_value = {
        "job_id": "job-123", "job_status": "jobs/job-123", "status": "PENDING",
    }

    assert operator.process_response({}, response) == "jobs/job-123"


@pytest.mark.parametrize("status_code,payload", [
    (200, {"job_id": "job-123", "job_status": "jobs/job-123", "status": "PENDING"}),
    (202, {"job_status": "jobs/job-123", "status": "PENDING"}),
    (202, {"job_id": "job-123", "status": "PENDING"}),
    (202, {"job_id": "job-123", "job_status": "jobs/job-123", "status": "STARTED"}),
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


def test_rejected_submission_leaves_scratch_eligible(operator, tmp_path):
    """Quiabo's validation rejection confirms it did not enqueue this file list."""
    operator.file_list_path = str(tmp_path / "filelist.txt")
    record = tmp_path / ".ocr-job.json"
    record.touch()
    with pytest.raises(AirflowException, match="422"):
        operator.process_response({}, Mock(status_code=422))
    assert not record.exists()
