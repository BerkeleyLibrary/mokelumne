"""Sequential, deferrable dispatch of PDF creation batches."""

import asyncio
import json
from collections.abc import AsyncIterator
from datetime import datetime, timedelta, timezone
from http import HTTPStatus
from itertools import count
from pathlib import Path
from typing import Any

from airflow.providers.standard.triggers.external_task import WorkflowTrigger
from airflow.sdk import BaseOperator, Context
from airflow.triggers.base import BaseTrigger, TriggerEvent
import requests

from mokelumne.util.pdf_batch_files import (
    BATCH_DAG_ID, DISPATCH, MANIFEST, PROCESSING, TERMINAL_STATES, checked_path,
    child_run_id, write_text,
)
from mokelumne.util.pdf_creation_cleanup_utils import dag_runs_url, get_api_session, get_run_state

BATCH_RUN_TIMEOUT = timedelta(hours=72)
BATCH_WAIT_TIMEOUT = timedelta(hours=96)
BATCH_API_CONNECTION = "pdf_batch_api"


class PdfBatchWait(BaseTrigger):
    """Wait for a child run or yield an event when its deadline expires."""

    def __init__(self, run_id: str, deadline: str) -> None:
        super().__init__()
        self.run_id = run_id
        self.deadline = deadline

    def serialize(self) -> tuple[str, dict[str, str]]:
        """Serialize arguments needed to restore the wait in the triggerer."""
        return (
            "mokelumne.util.pdf_batch_dispatch.PdfBatchWait",
            {"run_id": self.run_id, "deadline": self.deadline},
        )

    async def run(self) -> AsyncIterator[TriggerEvent]:
        """Poll run status without holding a worker slot."""
        trigger = WorkflowTrigger(
            external_dag_id=BATCH_DAG_ID,
            run_ids=[self.run_id],
            allowed_states=["success"],
            failed_states=["failed"],
            poke_interval=10,
        )
        remaining = datetime.fromisoformat(self.deadline) - datetime.now(timezone.utc)
        wait_limit = asyncio.timeout(remaining.total_seconds())
        try:
            async with wait_limit:
                async for event in trigger.run():
                    yield event
                    return
        except TimeoutError:
            if not wait_limit.expired():
                raise
            yield TriggerEvent({"status": "unconfirmed"})


class DispatchPdfBatches(BaseOperator):
    """Start one child at a time and persist progress in shared scratch."""

    template_fields = ("run_path",)

    def __init__(self, *, run_path: str, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.run_path = run_path

    def execute(self, context: Context) -> None:
        """Start processing or resume an interrupted dispatch."""
        self._advance()

    def execute_complete(
        self, _context: Context, event: dict[str, str], batch_number: int,
    ) -> None:
        """Continue from the batch that woke the parent."""
        parent = checked_path(Path(self.run_path))
        batch = parent / "batches" / child_run_id(parent.name, batch_number)
        state = event["status"]
        record_dispatch_state(batch, state)
        if state in TERMINAL_STATES:
            self._advance(batch_number + 1)

    def _advance(self, first_batch: int = 1) -> None:
        parent = checked_path(Path(self.run_path))
        batches = checked_path(parent / "batches")
        processing = json.loads(checked_path(batches / PROCESSING).read_text(encoding="utf-8"))
        base_url, session = get_api_session(BATCH_API_CONNECTION)
        url = dag_runs_url(base_url, BATCH_DAG_ID)
        with session:
            for number in count(first_batch):
                batch = checked_path(batches / child_run_id(parent.name, number))
                if not batch.is_dir():
                    return
                dispatch = checked_path(batch / DISPATCH)
                if dispatch.exists():
                    status = json.loads(dispatch.read_text(encoding="utf-8"))
                    if status["state"] in TERMINAL_STATES:
                        continue
                    if status["state"] == "unconfirmed":
                        return
                    deadline = datetime.fromisoformat(status["deadline"])
                else:
                    deadline = datetime.now(timezone.utc) + BATCH_WAIT_TIMEOUT
                    status = {"state": None, "deadline": deadline.isoformat()}
                    write_text(dispatch, json.dumps(status))

                remaining = deadline - datetime.now(timezone.utc)
                if remaining <= timedelta(0):
                    record_dispatch_state(batch, "unconfirmed")
                    return

                state = get_run_state(session, url, batch.name)
                if state in TERMINAL_STATES:
                    record_dispatch_state(batch, state)
                    continue
                if state is None:
                    create_child(session, url, batch.name, processing | {
                        "parent_run_id": parent.name,
                        "batch_number": number,
                        "manifest_file": str(checked_path(batch / MANIFEST)),
                    })
                self.defer(
                    trigger=PdfBatchWait(batch.name, deadline.isoformat()),
                    method_name="execute_complete",
                    kwargs={"batch_number": number},
                    timeout=remaining + timedelta(minutes=1),
                )


def record_dispatch_state(batch: Path, state: str) -> None:
    """Persist the state observed by the dispatcher without resetting its deadline."""
    path = checked_path(batch / DISPATCH)
    status = json.loads(path.read_text(encoding="utf-8"))
    write_text(path, json.dumps(status | {"state": state}))


def create_child(
    session: requests.Session, url: str, run_id: str, child_conf: dict[str, Any],
) -> None:
    """Create the planned child, accepting a concurrent creation of the same run."""
    response = session.post(
        url,
        json={"dag_run_id": run_id, "logical_date": None, "conf": child_conf},
        timeout=30,
    )
    if response.status_code != HTTPStatus.CONFLICT:
        response.raise_for_status()
