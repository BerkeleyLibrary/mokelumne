"""DAG for cleaning up PDF creation scratch directories."""

import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.sdk import Param, Variable, dag, get_current_context, task

from mokelumne.util.pdf_batch_files import PARENT_DAG_ID, TERMINAL_STATES, parent_directory
from mokelumne.util.pdf_creation_cleanup_utils import (
    batch_runs_finished,
    dag_runs_url,
    find_cleanup_runs,
    get_api_session,
    get_run_state,
    ocr_jobs_finished,
    remove_run_directory,
    validate_cleanup_directory,
)

logger = logging.getLogger(__name__)


@dag(
    dag_id="clean_up_create_pdfs",
    schedule=None,
    catchup=False,
    tags=["pdf", "cleanup"],
    params={
        "cleanup_window": Param(
            default=30,
            type="integer",
            minimum=1,
            title="Cleanup window (days)",
            description="Clean up completed PDF creation runs this many days old or older.",
        ),
        "max_days": Param(
            default=90,
            type="integer",
            minimum=1,
            title="Maximum lookback (days)",
            description="Only consider PDF creation runs completed within the last N days.",
        ),
        "dry_run": Param(
            default=True,
            type="boolean",
            title="Dry run",
            description="Log directories that would be removed without deleting them.",
        ),
    },
)
def clean_up_create_pdfs():
    """Clean up scratch directories from completed PDF creation runs."""

    @task
    def calculate_cutoff() -> dict[str, str]:
        context = get_current_context()
        cleanup_window = context["params"]["cleanup_window"]
        max_days = context["params"]["max_days"]

        if max_days <= cleanup_window:
            raise ValueError("max_days must be greater than cleanup_window")

        now = datetime.now(timezone.utc)

        return {
            "cutoff": (now - timedelta(days=cleanup_window)).isoformat(),
            "lookback": (now - timedelta(days=max_days)).isoformat(),
        }

    @task
    def find_eligible_runs(dates: dict[str, str]) -> list[str]:
        return find_cleanup_runs(
            cutoff=datetime.fromisoformat(dates["cutoff"]),
            lookback=datetime.fromisoformat(dates["lookback"]),
        )

    @task
    def remove_run_directories(run_ids: list[str]) -> None:
        """Remove eligible parent directories after rechecking active work."""
        if not run_ids:
            return
        dry_run = get_current_context()["params"]["dry_run"]
        scratch_base = Variable.get("pdf_creation_scratch_base")
        base_url, session = get_api_session()
        with session:
            for run_id in run_ids:
                parent = parent_directory(Path(scratch_base), run_id)
                if not validate_cleanup_directory(str(parent), scratch_base, run_id):
                    continue
                if (
                    get_run_state(session, dag_runs_url(base_url, PARENT_DAG_ID), run_id) not in TERMINAL_STATES
                    or not batch_runs_finished(parent, base_url, session)
                    or not ocr_jobs_finished(parent)
                ):
                    logger.info("Retaining PDF scratch with active or unresolved work: %s", parent)
                    continue
                if dry_run:
                    logger.info("DRY RUN: Would remove scratch directory: %s", parent)
                else:
                    remove_run_directory(str(parent))
                    logger.info("Removed scratch directory: %s", parent)

    remove_run_directories(find_eligible_runs(calculate_cutoff()))


clean_up_create_pdfs()
