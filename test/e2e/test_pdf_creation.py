"""Run the pdf_creation DAG using fixture data."""

import shutil
from collections.abc import Generator
from pathlib import Path
from tempfile import TemporaryDirectory

import pytest

from airflow_client.client import ApiClient
from airflow_client.client.api.dag_run_api import DagRunApi
from airflow_client.client.api.task_instance_api import TaskInstanceApi
from airflow_client.client.models.dag_run_response import DAGRunResponse
from airflow_client.client.models.trigger_dag_run_post_body import TriggerDAGRunPostBody

pytestmark = pytest.mark.live_ocr
FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"


@pytest.fixture
def clean_generated_outputs() -> Generator[None, None, None]:
    """Clear fixture outputs while preserving the pre-existing skipped PDF."""
    outputs = Path(__file__).resolve().parents[1] / "fixtures/pdf_creation/outputs"
    for output in outputs.iterdir():
        if output.name == "skipped.pdf":
            continue
        if output.is_dir() and not output.is_symlink():
            shutil.rmtree(output)
        else:
            output.unlink()
    yield


def run_pdf_fixture(
    api_client: ApiClient,
    dag_run_id: str,
    language: str,
    source_subdirectory: str = "pdf_creation/inputs",
    destination_subdirectory: str = "pdf_creation/outputs",
) -> DAGRunResponse:
    """Trigger the fixture Dag, wait for completion, and return its run details."""
    dag_runs = DagRunApi(api_client)
    run = dag_runs.trigger_dag_run(
        dag_id="pdf_creation",
        trigger_dag_run_post_body=TriggerDAGRunPostBody(
            dag_run_id=dag_run_id,
            note=f"Created by pytest: {dag_run_id}",
            logical_date=None,
            conf={
                "source_volume": "/opt/airflow/test/fixtures",
                "source_subdirectory": source_subdirectory,
                "destination_volume": "/opt/airflow/test/fixtures",
                "destination_subdirectory": destination_subdirectory,
                "language": language,
                "max_resolution": 200,
                "email": "pdf-test@example.com",
            },
        ),
    )
    assert run.dag_id == "pdf_creation"
    assert run.dag_run_id == dag_run_id

    dag_runs.wait_dag_run_until_finished(
        dag_id="pdf_creation", dag_run_id=dag_run_id,
        interval=1, _request_timeout=180.0,
    )
    return dag_runs.get_dag_run(dag_id="pdf_creation", dag_run_id=dag_run_id)


@pytest.fixture
def completed_pdf_run(
    api_client: ApiClient,
    dag_run_id: str,
    clean_generated_outputs: None,
) -> DAGRunResponse:
    """Run the PDF fixtures with English OCR enabled."""
    return run_pdf_fixture(api_client, dag_run_id, "eng")


@pytest.mark.usefixtures("completed_pdf_run")
def test_create_pdf_from_fixtures() -> None:
    """Write only the successful PDF alongside the pre-existing skipped PDF."""
    outputs = Path(__file__).resolve().parents[1] / "fixtures/pdf_creation/outputs"
    assert {output.name for output in outputs.iterdir()} == {"successful.pdf", "skipped.pdf"}
    assert all(output.is_file() for output in outputs.iterdir())


def test_fixture_run_failed(completed_pdf_run: DAGRunResponse) -> None:
    """Fail the run because the fixtures include a Tesseract processing error."""
    assert completed_pdf_run.state == "failed"


@pytest.mark.usefixtures("clean_generated_outputs")
def test_unavailable_language_fails_submission(api_client: ApiClient, dag_run_id: str) -> None:
    """Fail OCR submission for an unavailable language on a live Quiabo worker."""
    unavailable = "mokelumne_test_unavailable"
    run = run_pdf_fixture(api_client, dag_run_id, f"eng+{unavailable}")
    assert run.state == "failed"

    tasks = TaskInstanceApi(api_client)
    lookup = tasks.get_task_instance(
        dag_id=run.dag_id, dag_run_id=dag_run_id, task_id="fetch_ocr_languages",
    )
    assert lookup.state == "success"
    submissions = tasks.get_mapped_task_instances(
        dag_id=run.dag_id, dag_run_id=dag_run_id, task_id="process_document.submit_ocr_job",
    ).task_instances
    assert sorted(submission.state for submission in submissions) == ["failed", "failed", "skipped"]
    for submission in submissions:
        if submission.state == "failed":
            logs = tasks.get_log(
                dag_id=run.dag_id, dag_run_id=dag_run_id, task_id=submission.task_id,
                try_number=submission.try_number, map_index=submission.map_index,
                region_id=submission.region_id, region_index=submission.region_index,
                full_content=True,
            )
            assert f"OCR languages unavailable in Quiabo: {unavailable}" in str(logs.content)


@pytest.mark.parametrize(
    ("has_existing_pdf", "expected_state", "lookup_state"),
    [
        pytest.param(False, "failed", "upstream_failed", id="no-documents"),
        pytest.param(True, "success", "success", id="all-skipped"),
    ],
)
def test_run_without_pending_ocr_skips_language_lookup(
    api_client: ApiClient, dag_run_id: str, has_existing_pdf: bool, expected_state: str,
    lookup_state: str,
) -> None:
    """Avoid the shared HTTP lookup for empty and all-skipped runs."""
    # Airflow's run IDs do not allow pytest's parameter brackets.
    dag_run_id = dag_run_id.replace("[", "-").replace("]", "")
    with TemporaryDirectory(dir=FIXTURES) as directory:
        root = Path(directory)
        root.chmod(0o755)
        source = root / "inputs"
        destination = root / "outputs"
        source.mkdir()
        destination.mkdir()
        if has_existing_pdf:
            document = source / "existing"
            document.mkdir()
            (document / "page.tif").touch()
            (destination / "existing.pdf").touch()

        run = run_pdf_fixture(
            api_client, dag_run_id, "eng",
            source_subdirectory=str(source.relative_to(FIXTURES)),
            destination_subdirectory=str(destination.relative_to(FIXTURES)),
        )
        assert run.state == expected_state
        lookup = TaskInstanceApi(api_client).get_task_instance(
            dag_id=run.dag_id, dag_run_id=dag_run_id, task_id="fetch_ocr_languages",
        )
        assert lookup.state == lookup_state
