"""Remove completed create_pdfs scratch according to its retention policy."""

import logging
from datetime import datetime, timedelta, timezone
from urllib.parse import quote

from airflow.sdk import Param, Variable, dag, get_current_context, task
from requests import Session  # type: ignore[import-untyped]

from mokelumne.util import pdf_batch, pdf_batch_ocr, pdf_creation_cleanup_utils as cleanup

logger = logging.getLogger(__name__)


def is_eligible(
    session: Session,
    endpoint: str,
    cutoff: datetime,
    lookback: datetime,
    delete_on_success: bool,
) -> bool:
    """Check the current run state and age against the requested retention policy."""
    response = session.get(endpoint, timeout=30)
    response.raise_for_status()
    run = response.json()
    state, end = run["state"], run["end_date"]
    if state not in {"success", "failed"} or not end:
        return False
    ended = datetime.fromisoformat(end)
    return ended >= lookback and ((state == "success" and delete_on_success) or ended <= cutoff)


@dag(
    schedule=None,
    catchup=False,
    is_paused_upon_creation=True,
    max_active_runs=1,
    tags=["pdf", "cleanup"],
    params={
        "cleanup_window": Param(30, type="integer", minimum=1, title="Retention (days)"),
        "max_days": Param(90, type="integer", minimum=1, title="Maximum lookback (days)"),
        "dry_run": Param(True, type="boolean", title="Dry run"),
    },
)
def clean_up_create_pdfs() -> None:
    """Sweep scratch for completed batched PDF jobs."""

    @task(execution_timeout=timedelta(hours=2))
    def clean_up() -> None:
        """Sweep terminal runs after rechecking their scratch and OCR jobs."""
        params = get_current_context()["params"]
        if params["max_days"] <= params["cleanup_window"]:
            raise ValueError("max_days must be greater than cleanup_window.")
        now = datetime.now(timezone.utc)
        cutoff = now - timedelta(days=params["cleanup_window"])
        lookback = now - timedelta(days=params["max_days"])
        run_ids = cleanup.find_cleanup_runs(now, lookback, dag_id=pdf_batch.DAG_ID)
        if not run_ids:
            return
        scratch = Variable.get("pdf_creation_scratch_base")
        base_url, session = cleanup.get_api_session()
        with session:
            for run_id in run_ids:
                directory = pdf_batch.scratch_directory(scratch, run_id)
                if not directory.is_dir():
                    continue
                try:
                    snapshot = pdf_batch.load_snapshot(directory)
                except (OSError, ValueError):
                    logger.warning("Retaining scratch with an unreadable inventory for %s.", run_id)
                    continue
                delete_on_success = snapshot["settings"]["cleanup_after_successful_run"]
                encoded_id = quote(run_id, safe="")
                endpoint = f"{base_url}/api/v2/dags/{pdf_batch.DAG_ID}/dagRuns/{encoded_id}"
                if not is_eligible(session, endpoint, cutoff, lookback, delete_on_success):
                    continue
                if not pdf_batch_ocr.jobs_are_terminal(directory):
                    logger.info("Retaining scratch with unresolved Quiabo work for %s.", run_id)
                    continue
                if params["dry_run"]:
                    logger.info("Dry run would remove scratch for PDF run %s.", run_id)
                    continue
                if is_eligible(session, endpoint, cutoff, lookback, delete_on_success):
                    checked = pdf_batch.scratch_directory(scratch, run_id)
                    cleanup.remove_run_directory(str(checked))
                    logger.info("Removed scratch for PDF run %s.", run_id)

    clean_up()


clean_up_create_pdfs()
