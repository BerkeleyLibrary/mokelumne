"""Exercise parent retries, deferral and report publication using small on-disk batches."""

import json
from unittest.mock import MagicMock, Mock

import pytest
from airflow.sdk.exceptions import AirflowFailException, TaskDeferred
from jsonschema import ValidationError, validate

from mokelumne.util import pdf_batches as batches, pdf_dispatch
from test.util.dag_helper import get_dag

PARENT = get_dag(batches.PARENT_DAG)
CHILD = get_dag(batches.CHILD_DAG)


def test_parameter_limits():
    """Check the map and timeout limits exposed by both Dags."""
    size = PARENT.params.get_param("batch_size")
    assert size.value == 100
    with pytest.raises(ValidationError):
        validate(0, size.schema)
    with pytest.raises(ValidationError):
        validate(size.schema["maximum"] + 1, size.schema)
    for dag in (PARENT, CHILD):
        poll = dag.params.get_param("max_total_poll_time")
        assert poll.value == poll.schema["maximum"] == 2
    assert CHILD.dagrun_timeout == pdf_dispatch.CHILD_TIMEOUT
    assert pdf_dispatch.CHILD_WAIT > CHILD.dagrun_timeout


def test_retry_waits_for_same_child_and_continues_after_failure(pdf_batch_plan, monkeypatch):
    """Reattach to a queued or running child before advancing to the next manifest."""
    parent, _ = pdf_batch_plan
    operator = pdf_dispatch.DispatchPdfBatchesOperator(task_id="dispatch", run_path=str(parent),
                                                      batch_count=3)
    context = {"params": {key: PARENT.params[key] for key in batches.PROCESSING_PARAMS}}
    session = MagicMock()
    monkeypatch.setattr(pdf_dispatch, "get_api_session", lambda _: ("http://airflow", session))
    existing = {}

    def retrieve(url, **_):
        child = existing.get(url.rsplit("/", 1)[-1])
        return Mock(status_code=200, json=lambda: child) if child else Mock(status_code=404)

    def submit(_url, **request):
        payload = request["json"]
        child = existing[payload["dag_run_id"]] = dict(payload, state="queued")
        return Mock(status_code=201, json=lambda: child)

    session.get.side_effect = retrieve
    session.post.side_effect = submit
    first = batches.child_run_id(parent.name, 1)
    with pytest.raises(TaskDeferred) as waiting:
        operator.execute(context)
    assert waiting.value.trigger.run_ids == [first]
    existing[first]["state"] = "running"
    with pytest.raises(TaskDeferred) as retry:
        operator.execute(context)
    assert retry.value.trigger.run_ids == [first]
    assert session.post.call_count == 1
    # Airflow also reports a child Dag run timeout as failed.
    existing[first]["state"] = "failed"
    with pytest.raises(TaskDeferred) as next_batch:
        operator.dispatch(context, **retry.value.kwargs)
    assert next_batch.value.trigger.run_ids == [batches.child_run_id(parent.name, 2)]
    record = batches.batch_directory(parent, 1) / "dispatch.json"
    assert json.loads(record.read_text())["state"] == "failed"
    assert session.post.call_count == 2


def test_wait_deadline_publishes_partial_report(pdf_batch_plan, monkeypatch, tmp_path):
    """Publish known outcomes and identify both unresolved and untouched documents."""
    parent, source = pdf_batch_plan
    params = {key: PARENT.params[key] for key in batches.PROCESSING_PARAMS}
    first, second = [batches.batch_directory(parent, n) for n in (1, 2)]
    (first / "dispatch.json").write_text(json.dumps({"state": "success"}))
    result = {"document": {"source": str(source / "a")}, "status": "PUBLISHED",
              "output_path": "/out/a.pdf", "job_id": "test", "date_done": None, "error": None}
    (first / "report.json").write_text(json.dumps([result]))
    conf = dict(params, parent_run_id=parent.name, batch_number=2,
                manifest_file=str(second / "manifest.txt"))
    attempt = {"state": "unconfirmed", "deadline": 1, "conf": conf}
    (second / "dispatch.json").write_text(json.dumps(attempt))
    session = MagicMock()
    session.get.return_value.json.return_value = {
        "dag_run_id": second.name, "conf": conf, "state": "queued",
    }
    monkeypatch.setattr(pdf_dispatch, "get_api_session", lambda _: ("http://airflow", session))
    operator = pdf_dispatch.DispatchPdfBatchesOperator(
        task_id="dispatch", run_path=str(parent), batch_count=3,
    )
    with pytest.raises(AirflowFailException, match="deadline"):
        operator.execute({"params": params})
    session.post.assert_not_called()
    assert not (batches.batch_directory(parent, 3) / "dispatch.json").exists()

    summary = PARENT.get_task("generate_summary").python_callable
    monkeypatch.setitem(summary.__globals__, "static_files_run_dir", lambda *_: tmp_path)
    monkeypatch.setitem(summary.__globals__, "get_current_context", lambda: {"params": params})
    assert summary(str(parent), 3, str(source), "/out", parent.name) is False
    html = (tmp_path / "index.html").read_text()
    assert "1 published" in html and "/out/a.pdf" in html
    assert "Batch 2 has missing" in html and f"{source}/b</td><td>Unknown" in html
    assert "Batch 3: never dispatched" in html and f"{source}/c</td><td>Never dispatched" in html


def test_child_binds_run_and_parameters_to_dispatch(pdf_batch_plan, monkeypatch):
    """Only the dispatched run may use the batch workspace with its assigned parameters."""
    parent, _ = pdf_batch_plan
    directory = batches.batch_directory(parent, 1)
    params = {"parent_run_id": parent.name, "batch_number": 1,
              "manifest_file": str(directory / "manifest.txt"), "language": "eng"}
    (directory / "dispatch.json").write_text(json.dumps({"conf": params}))
    task = CHILD.get_task("batch_workspace").python_callable
    monkeypatch.setenv("AIRFLOW_VAR_PDF_CREATION_SCRATCH_BASE", str(parent.parent))
    monkeypatch.setitem(task.__globals__, "get_current_context", lambda: {"params": params})
    assert task(directory.name) == str(directory)
    with pytest.raises(ValueError, match="Child run ID"):
        task("another-run")
    params["language"] = "deu"
    with pytest.raises(ValueError, match="parameters do not match"):
        task(directory.name)

def test_batch_limit_honors_effective_airflow_configuration(monkeypatch):
    """A deployment can lower the map limit while raised limits retain a batch ceiling."""
    limit = PARENT.get_task("prepare_batches").python_callable.__globals__["batch_size_limit"]
    monkeypatch.setenv("AIRFLOW__CORE__MAX_MAP_LENGTH", "12")
    assert limit() == 12
    monkeypatch.setenv("AIRFLOW__CORE__MAX_MAP_LENGTH", "10000")
    assert limit() == 1024
