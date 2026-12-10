"""Utilities for cleaning up PDF creation scratch directories."""

import json
import logging
import re
import shutil
from datetime import datetime
from http import HTTPStatus
from pathlib import Path
from urllib.parse import quote

import requests

from mokelumne.util.pdf_batch_files import (
    BATCH_DAG_ID, DISPATCH, OCR_JOB, PARENT_DAG_ID, TERMINAL_STATES,
    batch_directories, checked_path,
)

logger = logging.getLogger(__name__)


def get_api_session(connection_id: str = "airflow_api") -> tuple[str, requests.Session]:
    """Create an authenticated session for the Airflow REST API."""
    from airflow.sdk.bases.hook import BaseHook

    conn = BaseHook.get_connection(connection_id)
    host = conn.host or ""
    base_url = host if "://" in host else f"{conn.schema or 'http'}://{host}"
    if conn.port:
        base_url = f"{base_url}:{conn.port}"

    session = requests.Session()

    response = session.post(
        f"{base_url}/auth/token",
        json={"username": conn.login, "password": conn.password},
        timeout=10,
    )
    response.raise_for_status()
    token = response.json()["access_token"]

    session.headers.update({"Authorization": f"Bearer {token}"})

    return base_url, session


def dag_runs_url(base_url: str, dag_id: str) -> str:
    """Return the public Dag run collection URL."""
    return f"{base_url}/api/v2/dags/{quote(dag_id, safe='')}/dagRuns"


def get_run_state(session: requests.Session, url: str, run_id: str) -> str | None:
    """Read the state of a run, or return None when it is absent."""
    response = session.get(f"{url}/{quote(run_id, safe='')}", timeout=30)
    if response.status_code == HTTPStatus.NOT_FOUND:
        return None
    response.raise_for_status()
    state = response.json()["state"]
    if not isinstance(state, str):
        raise ValueError(f"Airflow returned an invalid state for run {run_id}")
    return state


def batch_runs_finished(parent: Path, base_url: str, session: requests.Session) -> bool:
    """Check the current state of each child whose dispatch was attempted."""
    url = dag_runs_url(base_url, BATCH_DAG_ID)
    return all(
        get_run_state(session, url, batch.name) in TERMINAL_STATES
        for batch in batch_directories(parent) if checked_path(batch / DISPATCH).exists()
    )


def ocr_jobs_finished(parent: Path) -> bool:
    """Keep scratch for jobs still running or whose outcome cannot be confirmed."""
    from airflow.providers.http.hooks.http import HttpHook
    from celery.states import READY_STATES
    from mokelumne.util.pdf_utils import QUIABO_CONN_ID

    hook = HttpHook(method="GET", http_conn_id=QUIABO_CONN_ID)
    for marker in parent.glob(f"batches/batch__*/documents/*/{OCR_JOB}"):
        job = json.loads(checked_path(marker).read_text(encoding="utf-8"))
        if job["finished"]:
            continue
        endpoint = job["endpoint"]
        if not isinstance(endpoint, str) or not re.fullmatch(r"/jobs/[\w-]+", endpoint):
            logger.warning("OCR submission could not be confirmed for %s", marker.parent)
            return False
        response = hook.run(endpoint=endpoint, extra_options={"timeout": 10, "check_response": False})
        if response.status_code != HTTPStatus.OK or response.json().get("status") not in READY_STATES:
            logger.info("OCR job is outstanding or unavailable for %s", marker.parent)
            return False
    return True


def find_cleanup_runs(cutoff: datetime, lookback: datetime) -> list[str]:
    """Find completed PDF creation runs eligible for cleanup via the API."""
    base_url, session = get_api_session()

    eligible_runs = []

    # Fetch DAG runs completed within the cleanup window
    cursor = ""

    with session:
        while True:
            params = {
                "limit": 100,
                "end_date_lte": cutoff.isoformat(),
                "end_date_gte": lookback.isoformat(),
                "cursor": cursor,
            }

            response = session.get(
                dag_runs_url(base_url, PARENT_DAG_ID),
                params=params,
                timeout=30,
            )
            response.raise_for_status()

            payload = response.json()

            for run in payload["dag_runs"]:
                if run["state"] not in ("success", "failed"):
                    continue

                if not run["end_date"]:
                    continue

                end_date = datetime.fromisoformat(
                    run["end_date"].replace("Z", "+00:00")
                )

                if lookback <= end_date <= cutoff:
                    eligible_runs.append(run["dag_run_id"])

            cursor = payload.get("next_cursor")
            if not cursor:
                break

    logger.info("Found %d eligible PDF creation runs", len(eligible_runs))

    return eligible_runs


def expected_run_directory(
    run_directory: str,
    scratch_base: str,
    run_id: str,
) -> bool:
    """Check that the path matches the expected scratch directory."""
    run_path = Path(run_directory)
    scratch_path = Path(scratch_base).resolve()

    return (
        run_path.is_absolute()
        and run_path.parent == scratch_path
        and run_path.name == run_id
        and run_path != scratch_path
        and Path(run_id).name == run_id
        and run_id not in (".", "..")
    )


def safe_run_directory(
    run_directory: str,
    scratch_base: str,
    run_id: str,
) -> bool:
    """Return whether a recorded run directory is safe to remove."""
    run_path = Path(run_directory)

    return (
        expected_run_directory(run_directory, scratch_base, run_id)
        and not run_path.is_symlink()
        and run_path.is_dir()
        and run_path.resolve() == Path(scratch_base).resolve() / run_id
    )


def validate_cleanup_directory(
    run_directory: str,
    scratch_base: str,
    run_id: str,
) -> bool:
    """Validate a scratch directory, returning False if already removed."""
    run_path = Path(run_directory)

    if not expected_run_directory(run_directory, scratch_base, run_id):
        raise ValueError(
            f"Unexpected scratch directory for run {run_id}: {run_directory}"
        )

    if not run_path.exists() and not run_path.is_symlink():
        logger.info(
            "Scratch directory already removed for run %s: %s",
            run_id,
            run_directory,
        )
        return False

    if not safe_run_directory(run_directory, scratch_base, run_id):
        raise ValueError(
            f"Unsafe scratch directory for run {run_id}: {run_directory}"
        )

    return True


def remove_run_directory(run_directory: str) -> None:
    """Remove a scratch directory and its contents."""
    run_path = Path(run_directory)

    if not run_path.exists():
        logger.info("Scratch directory already removed: %s", run_directory)
        return

    shutil.rmtree(run_path)
