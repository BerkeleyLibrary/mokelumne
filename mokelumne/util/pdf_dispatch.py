"""Sequential, retryable dispatch of PDF batches through the Airflow REST API."""

import json
from datetime import timedelta
from http import HTTPStatus
from pathlib import Path
from time import time
from typing import Any

import requests
from airflow.providers.standard.triggers.external_task import DagStateTrigger
from airflow.sdk import BaseOperator, Context, DagRunState
from airflow.sdk.exceptions import AirflowFailException

from mokelumne.util import pdf_batches as batches, storage
from mokelumne.util.pdf_creation_cleanup_utils import get_api_session

CHILD_TIMEOUT = timedelta(hours=72)
# Allow another child its full running time before this one is admitted.
CHILD_WAIT = 2 * CHILD_TIMEOUT


def child_state(session: requests.Session, base_url: str, run_id: str,
                conf: dict, deadline: float) -> str:
    """Attach to an existing run or submit exactly the same run ID on retry."""
    url = f"{base_url}/api/v2/dags/{batches.CHILD_DAG}/dagRuns"
    response = session.get(f"{url}/{run_id}", timeout=30)
    if response.status_code == HTTPStatus.NOT_FOUND and time() < deadline:
        response = session.post(url, json={
            "dag_run_id": run_id, "logical_date": None, "conf": conf,
        }, timeout=30)
        if response.status_code == HTTPStatus.CONFLICT:
            response = session.get(f"{url}/{run_id}", timeout=30)
    response.raise_for_status()
    run = response.json()
    if run["dag_run_id"] != run_id or run["conf"] != conf:
        raise AirflowFailException(f"Unexpected configuration for child {run_id}")
    return str(run["state"])


class DispatchPdfBatchesOperator(BaseOperator):
    """Dispatch one child at a time, yielding the worker until that run ends."""

    template_fields = ("run_path", "batch_count")

    def __init__(self, *, run_path: str, batch_count: int, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.run_path = run_path
        self.batch_count = batch_count

    def execute(self, context: Context) -> None:
        """Resume from the first batch without a confirmed terminal outcome."""
        self.dispatch(context, number=1)

    def dispatch(self, context: Context, number: int, event: Any = None) -> None:
        """Recheck the child after a trigger wakes or a worker retries."""
        del event  # The API supplies the authoritative state on every resume.
        parent = Path(self.run_path)
        processing = {key: context["params"][key] for key in batches.PROCESSING_PARAMS}
        base_url, session = get_api_session("pdf_batch_api")
        with session:
            for index in range(number, int(self.batch_count) + 1):
                directory = batches.batch_directory(parent, index)
                record = directory / "dispatch.json"
                conf = dict(processing, parent_run_id=parent.name, batch_number=index,
                            manifest_file=str(directory / "manifest.txt"))
                if record.is_symlink():
                    raise ValueError(f"Unsafe dispatch record: {record}")
                if record.exists():
                    attempt = json.loads(record.read_text(encoding="utf-8"))
                    if attempt["state"] in batches.TERMINAL:
                        continue
                else:
                    attempt = {
                        "state": "unconfirmed", "deadline": time() + CHILD_WAIT.total_seconds(),
                        "conf": conf,
                    }
                    storage.atomic_write_text(record, json.dumps(attempt))
                state = child_state(session, base_url, directory.name,
                                    attempt["conf"], attempt["deadline"])
                if state in batches.TERMINAL:
                    attempt["state"] = state
                    storage.atomic_write_text(record, json.dumps(attempt))
                    continue
                remaining = attempt["deadline"] - time()
                if remaining <= 0:
                    raise AirflowFailException(
                        f"Child {directory.name} still {state} at wait deadline"
                    )
                self.defer(
                    trigger=DagStateTrigger(
                        dag_id=batches.CHILD_DAG, run_ids=[directory.name],
                        # The provider annotates the equivalent core enum.
                        states=[DagRunState.SUCCESS, DagRunState.FAILED],  # type: ignore[list-item]
                        poll_interval=15,
                    ),
                    method_name="dispatch", kwargs={"number": index},
                    timeout=timedelta(seconds=remaining),
                )
