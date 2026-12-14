"""Exercise the single-batch handoff with simulated OCR outcomes."""

import json
from copy import copy
from pathlib import Path
from shutil import copyfile
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from airflow.sdk.exceptions import AirflowFailException, AirflowSkipException, DagRunTriggerException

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
    assert "load_manifest" in CHILD.get_task("process_document.check_if_processed").upstream_task_ids
    assert not CHILD.get_task("write_batch_report").do_xcom_push


def test_three_document_handoff(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog) -> None:
    """Pass three documents through the real task callables without a Quiabo service."""
    inputs = FIXTURE / "inputs"
    destination = tmp_path / "outputs"
    destination.mkdir()
    fixture_pdf = FIXTURE / "outputs" / "skipped.pdf"
    copyfile(fixture_pdf, destination / "skipped.pdf")
    monkeypatch.setenv("AIRFLOW_VAR_PDF_CREATION_SCRATCH_BASE", str(tmp_path))
    prepare = PARENT.get_task("prepare_batch").python_callable
    context = {
        "run_id": "manual__fixture",
        "params": {
            "source_volume": str(inputs.parent),
            "source_subdirectory": inputs.name,
            "destination_volume": str(tmp_path),
            "destination_subdirectory": destination.name,
            "language": "eng",
            "max_resolution": 200,
            "timeout_scaling_factor": 1.5,
        },
    }
    get_context = Mock(return_value=context)
    monkeypatch.setitem(prepare.__globals__, "get_current_context", get_context)
    prepared = prepare()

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
    assert set(trigger.conf) == set(context["params"]) | {"parent_run_id", "manifest_file"}

    get_context.return_value = {"run_id": "manual__direct_trigger", "params": trigger.conf}
    batch_paths = CHILD.get_task("batch_paths").python_callable
    with pytest.raises(AirflowFailException, match="does not match"):
        batch_paths()

    get_context.return_value["run_id"] = trigger.dag_run_id
    paths = batch_paths()
    manifest = Path(trigger.conf["manifest_file"])
    assert manifest.parent == Path(paths["batch"])
    documents = CHILD.get_task("load_manifest").python_callable(
        paths["batch"], paths["source"], str(manifest),
    )
    results = [
        process_fixture_document(document, destination, fixture_pdf, tmp_path)
        for document in documents
    ]
    with pytest.raises(AirflowFailException, match="failed to publish"):
        CHILD.get_task("write_batch_report").python_callable(paths["batch"], documents, results[::-1])

    report = json.loads((manifest.parent / pdf_batch.REPORT_NAME).read_text(encoding="utf-8"))
    assert [(Path(row["document"]["source"]).name, row["status"]) for row in report] == [
        ("skipped", "PDF_ALREADY_EXISTS"),
        ("successful", "PUBLISHED"),
        ("tesseract-failure", "OCR_JOB_FAILED"),
    ]
    assert sorted(pdf.name for pdf in destination.iterdir()) == ["skipped.pdf", "successful.pdf"]

    get_context.return_value = context
    with caplog.at_level("INFO"), pytest.raises(AirflowFailException, match="failed to publish"):
        PARENT.get_task("read_batch_report").python_callable()
    assert "PDF_ALREADY_EXISTS" in caplog.text and "OCR_JOB_FAILED" in caplog.text


def process_fixture_document(
    document: dict[str, str], destination: Path, fixture_pdf: Path, scratch: Path,
) -> dict:
    """Drive the result-handling tasks with a simulated terminal Quiabo response."""
    ti = mock_ti(map_index=0)
    check = CHILD.get_task("process_document.check_if_processed").python_callable
    check_job = CHILD.get_task("process_document.check_job_status").python_callable
    validate = CHILD.get_task("process_document.validate_pdf").python_callable
    publish = CHILD.get_task("process_document.publish_pdf").python_callable
    outcome = CHILD.get_task("process_document.return_document_status").python_callable

    try:
        check(document, str(destination), ti)
    except AirflowSkipException:
        return outcome(document, ti)

    if document["output"] == "tesseract-failure.pdf":
        with pytest.raises(AirflowFailException, match="FAILURE"):
            check_job(document, {"id": "failed", "status": "FAILURE", "result": "Fixture error"}, ti)
    else:
        output = scratch / document["output"]
        copyfile(fixture_pdf, output)
        job = check_job(document, {
            "id": "published",
            "status": "SUCCESS",
            "result": {"output_path": str(output), "sha256": sha256_for_file(output)},
        }, ti)
        publish(document, validate(document, job, ti), str(destination), ti)
    return outcome(document, ti)
