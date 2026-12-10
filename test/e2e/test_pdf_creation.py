"""Run the parent and child PDF Dags using local OCR fixtures."""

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

from mokelumne.plugins.static_files.helpers import static_file_path
from mokelumne.util.pdf_batches import CHILD_DAG, child_run_id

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
    batch_size: int = 100,
) -> DAGRunResponse:
    """Trigger the fixture Dag, wait for completion, and return its run details."""
    dag_runs = DagRunApi(api_client)
    run = dag_runs.trigger_dag_run(
        dag_id="create_pdfs",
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
                "batch_size": batch_size,
            },
        ),
    )
    assert run.dag_id == "create_pdfs"
    assert run.dag_run_id == dag_run_id

    dag_runs.wait_dag_run_until_finished(
        dag_id="create_pdfs", dag_run_id=dag_run_id,
        interval=2, _request_timeout=360.0,
    )
    return dag_runs.get_dag_run(dag_id="create_pdfs", dag_run_id=dag_run_id)


@pytest.mark.usefixtures("clean_generated_outputs")
def test_create_pdf_from_fixtures(api_client: ApiClient, dag_run_id: str) -> None:
    """Publish a combined report for successful, skipped and failed OCR documents."""
    run = run_pdf_fixture(api_client, dag_run_id, "eng")
    assert run.state == "failed"
    outputs = FIXTURES / "pdf_creation/outputs"
    assert {output.name for output in outputs.iterdir()} == {"successful.pdf", "skipped.pdf"}
    assert (outputs / "successful.pdf").read_bytes().startswith(b"%PDF-")
    report = static_file_path(Path(run.dag_id) / dag_run_id / "index.html").read_text()
    assert "3 total: 1 published, 1 skipped, 1 failed" in report
    assert "OCR_JOB_FAILED" in report


def test_next_batch_runs_after_ocr_failure(api_client: ApiClient, dag_run_id: str) -> None:
    """A terminal failure in batch one permits batch two to publish its PDF."""
    with TemporaryDirectory(dir=FIXTURES) as directory:
        root = Path(directory)
        root.chmod(0o755)
        source, destination = root / "inputs", root / "outputs"
        destination.mkdir()
        fixtures = FIXTURES / "pdf_creation/inputs"
        shutil.copytree(fixtures / "tesseract-failure", source / "a-fails")
        shutil.copytree(fixtures / "successful", source / "b-succeeds")
        run = run_pdf_fixture(api_client, dag_run_id, "eng", str(source.relative_to(FIXTURES)),
                              str(destination.relative_to(FIXTURES)), batch_size=1)
        assert run.state == "failed"
        assert (destination / "b-succeeds.pdf").read_bytes().startswith(b"%PDF-")
        runs = DagRunApi(api_client)
        first, second = [runs.get_dag_run(dag_id=CHILD_DAG, dag_run_id=child_run_id(dag_run_id, n))
                         for n in (1, 2)]
        assert (first.state, second.state) == ("failed", "success")
        assert first.end_date is not None and second.start_date is not None
        assert first.end_date <= second.start_date


@pytest.mark.usefixtures("clean_generated_outputs")
def test_unavailable_language_fails_submission(api_client: ApiClient, dag_run_id: str) -> None:
    """Fail OCR submission for an unavailable language on a live Quiabo worker."""
    unavailable = "mokelumne_test_unavailable"
    run = run_pdf_fixture(api_client, dag_run_id, f"eng+{unavailable}")
    assert run.state == "failed"

    tasks = TaskInstanceApi(api_client)
    lookup = tasks.get_task_instance(
        dag_id=CHILD_DAG, dag_run_id=child_run_id(dag_run_id, 1), task_id="fetch_ocr_languages",
    )
    assert lookup.state == "success"
    submissions = tasks.get_mapped_task_instances(
        dag_id=CHILD_DAG, dag_run_id=child_run_id(dag_run_id, 1), task_id="process_document.submit_ocr_job",
    ).task_instances
    assert sorted(submission.state for submission in submissions) == ["failed", "failed", "skipped"]
    for submission in submissions:
        if submission.state == "failed":
            logs = tasks.get_log(
                dag_id=CHILD_DAG, dag_run_id=child_run_id(dag_run_id, 1), task_id=submission.task_id,
                try_number=submission.try_number, map_index=submission.map_index,
                full_content=True,
            )
            assert f"OCR languages unavailable in Quiabo: {unavailable}" in str(logs.content)


def test_no_documents_fails_discovery(api_client: ApiClient, dag_run_id: str) -> None:
    """Fail the parent without dispatching an empty batch."""
    with TemporaryDirectory(dir=FIXTURES) as directory:
        root = Path(directory)
        root.chmod(0o755)
        subdir = str(root.relative_to(FIXTURES))
        run = run_pdf_fixture(api_client, dag_run_id, "eng", subdir, subdir)
        assert run.state == "failed"
        dispatch = TaskInstanceApi(api_client).get_task_instance(
            dag_id=run.dag_id, dag_run_id=dag_run_id, task_id="dispatch_batches",
        )
        assert dispatch.state == "upstream_failed"


def test_all_skipped_batches(api_client: ApiClient, dag_run_id: str) -> None:
    """Run two child batches and publish their skipped outcomes without contacting OCR."""
    with TemporaryDirectory(dir=FIXTURES) as directory:
        root = Path(directory)
        root.chmod(0o755)
        source, destination = root / "inputs", root / "outputs"
        source.mkdir()
        destination.mkdir()
        for name in ("a", "b"):
            document = source / name
            document.mkdir()
            (document / "page.tif").touch()
            (destination / f"{name}.pdf").touch()
        run = run_pdf_fixture(api_client, dag_run_id, "eng", str(source.relative_to(FIXTURES)),
                              str(destination.relative_to(FIXTURES)), batch_size=1)
        assert run.state == "success"
        for number in (1, 2):
            lookup = TaskInstanceApi(api_client).get_task_instance(
                dag_id=CHILD_DAG, dag_run_id=child_run_id(dag_run_id, number),
                task_id="fetch_ocr_languages",
            )
            assert lookup.state == "skipped"
