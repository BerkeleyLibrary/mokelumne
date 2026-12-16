"""Exercise the single-batch handoff with simulated OCR outcomes."""

import json
from copy import copy
from pathlib import Path
from shutil import copyfile
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import Mock

import pytest
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import Context, DAG
from airflow.sdk.exceptions import (
    AirflowFailException,
    AirflowSkipException,
    DagRunTriggerException,
)
from airflow.sdk.types import TaskInstance

from mokelumne.util import pdf_batch
from mokelumne.util.file_transfer import sha256_for_file
from test.conftest import mock_ti
from test.util.dag_helper import get_dag

PARENT = get_dag(pdf_batch.PARENT_DAG_ID)
CHILD = get_dag(pdf_batch.CHILD_DAG_ID)
FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "pdf_creation"


def test_single_batch_topology() -> None:
    """Map only inside the child and read the report after the child finishes."""
    dispatch = PARENT.get_task("dispatch_batch")
    assert dispatch.trigger_dag_id == CHILD.dag_id
    assert dispatch.wait_for_completion
    assert dispatch.upstream_task_ids == {"prepare_batch"}
    assert dispatch.downstream_task_ids == {"read_batch_report"}
    assert not PARENT.get_task("read_batch_report").do_xcom_push
    assert CHILD.get_task("load_manifest").task_group is CHILD.task_group
    check = CHILD.get_task("process_document.check_if_processed")
    assert "load_manifest" in check.upstream_task_ids
    assert not CHILD.get_task("write_batch_report").do_xcom_push


@pytest.mark.parametrize("task_id", [
    "check_if_processed", "return_document_status", "submit_ocr_job", "await_job_completion",
])
@pytest.mark.parametrize("directory", ["991076070819706532", "991076070819706532_C123"])
def test_document_map_index_renders_directory_as_string(task_id: str, directory: str) -> None:
    """Keep numeric and alphanumeric source directory names as task labels.

    :param str task_id: Mapped task within the document task group.
    :param str directory: Source directory name and expected label.
    """
    operator = copy(CHILD.get_task(f"process_document.{task_id}"))
    document = {"source": f"/srv/pa/main/{directory}", "output": f"{directory}.pdf"}
    if "op_kwargs" in operator.template_fields:
        operator.op_kwargs = {"document": document}
    else:
        operator.document = document

    assert operator.render_template(operator.map_index_template, {"task": operator}) == directory


@pytest.mark.parametrize("parent_run_id", ["manual__fixture", "123"])
def test_three_document_handoff(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    parent_run_id: str,
) -> None:
    """Pass three documents through the real task callables without a Quiabo service."""
    destination = tmp_path / "123"
    destination.mkdir()
    fixture_pdf = FIXTURE / "outputs" / "skipped.pdf"
    copyfile(fixture_pdf, destination / "skipped.pdf")
    monkeypatch.setenv("AIRFLOW_VAR_PDF_CREATION_SCRATCH_BASE", str(tmp_path))
    context: dict[str, Any] = {
        "run_id": parent_run_id,
        "params": {
            "source_volume": str(FIXTURE),
            "source_subdirectory": "inputs",
            "destination_volume": str(tmp_path),
            "destination_subdirectory": destination.name,
            "language": "eng",
            "max_resolution": 200,
            "timeout_scaling_factor": 1.5,
        },
    }
    trigger = dispatch_batch(run_metadata_task(PARENT, "prepare_batch", context))
    assert trigger.conf is not None
    manifest = Path(trigger.conf["manifest_file"])
    assert trigger.conf == context["params"] | {
        "parent_run_id": parent_run_id,
        "manifest_file": str(manifest),
    }
    with pytest.raises(AirflowFailException, match="does not match"):
        run_metadata_task(CHILD, "batch_paths", {
            "run_id": "manual__direct_trigger", "params": trigger.conf,
        })

    paths = run_metadata_task(CHILD, "batch_paths", {
        "run_id": trigger.dag_run_id, "params": trigger.conf,
    })
    assert manifest.parent == Path(paths["batch"])
    documents = CHILD.get_task("load_manifest").python_callable(
        paths["batch"], paths["source"], str(manifest),
    )
    results = [
        process_fixture_document(document, destination, fixture_pdf, tmp_path)
        for document in documents
    ]
    write_report = CHILD.get_task("write_batch_report").python_callable
    with pytest.raises(AirflowFailException, match="failed to publish"):
        write_report(paths["batch"], documents, results[::-1])

    report = json.loads((manifest.parent / pdf_batch.REPORT_NAME).read_text(encoding="utf-8"))
    assert [(Path(row["document"]["source"]).name, row["status"]) for row in report] == [
        ("skipped", "PDF_ALREADY_EXISTS"),
        ("successful", "PUBLISHED"),
        ("tesseract-failure", "OCR_JOB_FAILED"),
    ]
    assert sorted(pdf.name for pdf in destination.iterdir()) == ["skipped.pdf", "successful.pdf"]

    with caplog.at_level("INFO"), pytest.raises(AirflowFailException, match="failed to publish"):
        run_metadata_task(PARENT, "read_batch_report", context)
    assert "PDF_ALREADY_EXISTS" in caplog.text and "OCR_JOB_FAILED" in caplog.text


def run_metadata_task(dag: DAG, task_id: str, values: dict[str, Any]) -> Any:
    """Render and execute a task using Dag run metadata in the Airflow context."""
    operator = copy(dag.get_task(task_id))
    assert isinstance(operator, PythonOperator)
    context = cast(Context, values.copy())
    operator.render_template_fields(context)
    return operator.execute(context)


def dispatch_batch(prepared: dict[str, Any]) -> DagRunTriggerException:
    """Render the parent trigger from its XComs and capture the child run request."""
    dispatch = copy(PARENT.get_task("dispatch_batch"))
    ti = Mock()
    ti.get_dag.return_value = SimpleNamespace(is_paused=False)
    ti.xcom_pull.side_effect = lambda *, key, **_: prepared[key]
    dispatch.render_template_fields({"ti": ti, "task_instance": ti})
    with pytest.raises(DagRunTriggerException) as requested:
        dispatch.execute({"ti": ti})
    trigger = requested.value
    assert trigger.trigger_dag_id == CHILD.dag_id
    assert trigger.dag_run_id == prepared["child_run_id"]
    return trigger


def run_document_task(task_id: str, ti: TaskInstance, **kwargs: Any) -> Any:
    """Execute a mapped task with resolved inputs and an injected task instance."""
    operator = copy(CHILD.get_task(f"process_document.{task_id}"))
    assert isinstance(operator, PythonOperator)
    operator.op_kwargs = kwargs
    return operator.execute(cast(Context, {"ti": ti}))


def process_fixture_document(
    document: dict[str, str], destination: Path, fixture_pdf: Path, scratch: Path,
) -> dict[str, Any]:
    """Drive the result-handling tasks with a simulated terminal Quiabo response."""
    ti = mock_ti(map_index=0)

    try:
        run_document_task(
            "check_if_processed", ti, document=document, destination=str(destination),
        )
    except AirflowSkipException:
        pass
    else:
        if document["output"] == "tesseract-failure.pdf":
            with pytest.raises(AirflowFailException, match="FAILURE"):
                run_document_task("check_job_status", ti, document=document, job={
                    "id": "failed", "status": "FAILURE", "result": "Fixture error",
                })
        else:
            output = scratch / document["output"]
            copyfile(fixture_pdf, output)
            job = run_document_task("check_job_status", ti, document=document, job={
                "id": "published",
                "status": "SUCCESS",
                "result": {"output_path": str(output), "sha256": sha256_for_file(output)},
            })
            validated = run_document_task("validate_pdf", ti, document=document, job=job)
            run_document_task(
                "publish_pdf", ti, document=document, job=validated, destination=str(destination),
            )
    return cast(dict[str, Any], run_document_task("return_document_status", ti, document=document))
