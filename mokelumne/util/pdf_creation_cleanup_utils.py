"""Utilities for cleaning up PDF creation scratch directories."""

import logging
import shutil
from datetime import datetime
from pathlib import Path

import requests
from airflow.sdk import BaseHook

logger = logging.getLogger(__name__)


def get_api_session(conn_id: str = "airflow_api") -> tuple[str, requests.Session]:
    """Create an authenticated session for the Airflow REST API."""
    conn = BaseHook.get_connection(conn_id)
    base_url = str(conn.host)
    if "://" not in base_url:
        base_url = f"{conn.schema or 'http'}://{base_url}"
    if conn.port:
        base_url = f"{base_url}:{conn.port}"

    session = requests.Session()

    response = session.post(
        f"{base_url}/auth/token",
        json={
            "username": conn.login,
            "password": conn.password,
        },
        timeout=10,
    )
    response.raise_for_status()

    token = response.json()["access_token"]
    session.headers.update({"Authorization": f"Bearer {token}"})

    return base_url, session


def find_cleanup_runs(cutoff: datetime, lookback: datetime) -> list[str]:
    """Find completed PDF creation runs eligible for cleanup via the API."""
    base_url, session = get_api_session()

    eligible_runs = []

    # Fetch DAG runs completed within the cleanup window
    cursor = ""

    with session:
        while True:
            params: dict[str, str | int] = {
                "limit": 100,
                "end_date_lte": cutoff.isoformat(),
                "end_date_gte": lookback.isoformat(),
                "cursor": cursor,
            }

            response = session.get(
                f"{base_url}/api/v2/dags/create_pdfs/dagRuns",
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
