"""Run PDF creation batches using fixture data."""

import shutil
from collections.abc import Generator
from pathlib import Path
from tempfile import TemporaryDirectory

import pytest

from airflow_client.client import ApiClient
from airflow_client.client.api.dag_api import DAGApi
from airflow_client.client.api.dag_run_api import DagRunApi
from airflow_client.client.api.task_instance_api import TaskInstanceApi
from airflow_client.client.models.dag_patch_body import DAGPatchBody
from airflow_client.client.models.dag_run_response import DAGRunResponse
from airflow_client.client.models.trigger_dag_run_post_body import TriggerDAGRunPostBody

from mokelumne.util.pdf_batch_files import BATCH_DAG_ID, PARENT_DAG_ID, child_run_id
from mokelumne.plugins.static_files.helpers import static_files_run_dir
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
    batch_size: int = 1,
) -> DAGRunResponse:
    """Trigger the fixture Dag, wait for completion, and return its run details."""
    DAGApi(api_client).patch_dag(PARENT_DAG_ID, DAGPatchBody(is_paused=False))
    dag_runs = DagRunApi(api_client)
    run = dag_runs.trigger_dag_run(
        dag_id=PARENT_DAG_ID,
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
    assert run.dag_id == PARENT_DAG_ID
    assert run.dag_run_id == dag_run_id

    dag_runs.wait_dag_run_until_finished(
        dag_id=PARENT_DAG_ID, dag_run_id=dag_run_id,
        interval=1, _request_timeout=180.0,
    )
    return dag_runs.get_dag_run(dag_id=PARENT_DAG_ID, dag_run_id=dag_run_id)


@pytest.fixture
def completed_pdf_run(
    api_client: ApiClient,
    dag_run_id: str,
    clean_generated_outputs: None,
) -> DAGRunResponse:
    """Run the PDF fixtures with English OCR enabled."""
    return run_pdf_fixture(api_client, dag_run_id, "eng")


@pytest.mark.live_ocr
@pytest.mark.usefixtures("completed_pdf_run")
def test_create_pdf_from_fixtures() -> None:
    """Write only the successful PDF alongside the pre-existing skipped PDF."""
    outputs = Path(__file__).resolve().parents[1] / "fixtures/pdf_creation/outputs"
    assert {output.name for output in outputs.iterdir()} == {"successful.pdf", "skipped.pdf"}
    assert all(output.is_file() for output in outputs.iterdir())


@pytest.mark.live_ocr
def test_fixture_run_failed(completed_pdf_run: DAGRunResponse) -> None:
    """Fail the run because the fixtures include a Tesseract processing error."""
    assert completed_pdf_run.state == "failed"


@pytest.mark.live_ocr
@pytest.mark.usefixtures("clean_generated_outputs")
def test_unavailable_language_fails_submission(api_client: ApiClient, dag_run_id: str) -> None:
    """Fail OCR submission for an unavailable language on a live Quiabo worker."""
    unavailable = "mokelumne_test_unavailable"
    run = run_pdf_fixture(api_client, dag_run_id, f"eng+{unavailable}", batch_size=3)
    assert run.state == "failed"

    tasks = TaskInstanceApi(api_client)
    child_id = child_run_id(dag_run_id, 1)
    lookup = tasks.get_task_instance(
        dag_id=BATCH_DAG_ID, dag_run_id=child_id, task_id="fetch_ocr_languages",
    )
    assert lookup.state == "success"
    submissions = tasks.get_mapped_task_instances(
        dag_id=BATCH_DAG_ID, dag_run_id=child_id, task_id="process_document.submit_ocr_job",
    ).task_instances
    assert sorted(submission.state for submission in submissions) == ["failed", "failed", "skipped"]
    for submission in submissions:
        if submission.state == "failed":
            logs = tasks.get_log(
                dag_id=BATCH_DAG_ID, dag_run_id=child_id, task_id=submission.task_id,
                try_number=submission.try_number, map_index=submission.map_index,
                full_content=True,
            )
            assert f"OCR languages unavailable in Quiabo: {unavailable}" in str(logs.content)


def test_all_skipped_documents_complete_in_sequential_batches(api_client: ApiClient, dag_run_id: str) -> None:
    """Exercise real dispatch and deferral with two one-document batches."""
    with TemporaryDirectory(dir=FIXTURES) as directory:
        root = Path(directory)
        root.chmod(0o755)
        source = root / "inputs"
        destination = root / "outputs"
        source.mkdir()
        destination.mkdir()
        for name in ("first", "second"):
            document = source / name
            document.mkdir()
            (document / "page.tif").touch()
            (destination / f"{name}.pdf").touch()

        run = run_pdf_fixture(
            api_client, dag_run_id, "eng",
            source_subdirectory=str(source.relative_to(FIXTURES)),
            destination_subdirectory=str(destination.relative_to(FIXTURES)),
        )

        assert run.state == "success"
        dag_runs = DagRunApi(api_client)
        first = dag_runs.get_dag_run(BATCH_DAG_ID, child_run_id(dag_run_id, 1))
        second = dag_runs.get_dag_run(BATCH_DAG_ID, child_run_id(dag_run_id, 2))
        assert first.state == second.state == "success"
        assert first.end_date is not None and second.start_date is not None
        assert first.end_date <= second.start_date
        tasks = TaskInstanceApi(api_client)
        for child in (first, second):
            lookup = tasks.get_task_instance(BATCH_DAG_ID, child.dag_run_id, "fetch_ocr_languages")
            assert lookup.state == "skipped"
        report = static_files_run_dir(run.dag_id, run.dag_run_id) / "index.html"
        assert "2 total: 0 published, 2 skipped, 0 failed" in report.read_text(encoding="utf-8")


def test_empty_source_fails_before_dispatch(api_client: ApiClient, dag_run_id: str) -> None:
    """Reject an empty source in the parent before it dispatches any child."""
    with TemporaryDirectory(dir=FIXTURES) as directory:
        root = Path(directory)
        root.chmod(0o755)
        run = run_pdf_fixture(
            api_client, dag_run_id, "eng",
            source_subdirectory=str(root.relative_to(FIXTURES)),
        )

        assert run.state == "failed"
        dispatch = TaskInstanceApi(api_client).get_task_instance(
            PARENT_DAG_ID, dag_run_id, "dispatch_batches",
        )
        assert dispatch.state == "upstream_failed"


def test_failed_child_still_allows_later_batch(api_client: ApiClient, dag_run_id: str) -> None:
    """Continue after an invalid child manifest and report its missing results."""
    with TemporaryDirectory(dir=FIXTURES) as directory:
        root = Path(directory)
        root.chmod(0o755)
        source = root / "inputs"
        destination = root / "outputs"
        outside = root / "outside"
        source.mkdir()
        destination.mkdir()
        outside.mkdir()
        (outside / "page.tif").touch()
        (source / "a-invalid").symlink_to("../outside", target_is_directory=True)
        (source / "b-existing").mkdir()
        (source / "b-existing" / "page.tif").touch()
        (destination / "b-existing.pdf").touch()

        run = run_pdf_fixture(
            api_client, dag_run_id, "eng",
            source_subdirectory=str(source.relative_to(FIXTURES)),
            destination_subdirectory=str(destination.relative_to(FIXTURES)),
        )

        assert run.state == "failed"
        dag_runs = DagRunApi(api_client)
        first = dag_runs.get_dag_run(BATCH_DAG_ID, child_run_id(dag_run_id, 1))
        second = dag_runs.get_dag_run(BATCH_DAG_ID, child_run_id(dag_run_id, 2))
        assert first.state == "failed"
        assert second.state == "success"
        report = static_files_run_dir(run.dag_id, run.dag_run_id) / "index.html"
        assert "2 total: 0 published, 1 skipped, 0 failed, 1 unresolved" in report.read_text(encoding="utf-8")
