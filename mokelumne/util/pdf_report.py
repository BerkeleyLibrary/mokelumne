"""Build the static HTML summary for the ``create_pdfs`` DAG."""

import json
from collections.abc import Iterable
from pathlib import Path
from typing import NotRequired, TypedDict

from mokelumne.templates import render
from mokelumne.util.pdf_batch_files import (
    DISPATCH, MANIFEST, RESULTS, batch_directories, checked_path, read_manifest,
)

PUBLISHED = "PUBLISHED"
PDF_ALREADY_EXISTS = "PDF_ALREADY_EXISTS"
OCR_SUCCESS = "SUCCESS"
OUTCOME_UNKNOWN = "OUTCOME_UNKNOWN"
NOT_DISPATCHED = "NOT_DISPATCHED"
SUCCESSFUL_RESULTS = {PUBLISHED, PDF_ALREADY_EXISTS}

class FinishedOcrJob(TypedDict):
    """Final status payload from the Quiabo job endpoint."""

    status: str
    id: NotRequired[str]
    result: NotRequired[object]
    date_done: NotRequired[str | None]


class JobResult(TypedDict):
    """One normalized row in the PDF creation report."""

    job_id: str | None
    status: str
    output_path: str | None
    date_done: str | None
    error: str | None
    document: NotRequired[dict[str, str]]


def collect_batch_results(parent: Path) -> tuple[list[JobResult], list[dict[str, str]]]:
    """Reconcile each child report with its manifest and dispatch state."""
    results: list[JobResult] = []
    issues: list[dict[str, str]] = []
    for batch in batch_directories(parent):
        manifest = read_manifest(batch / MANIFEST)
        dispatch = checked_path(batch / DISPATCH)
        state = "not dispatched"
        if dispatch.exists():
            state = json.loads(dispatch.read_text(encoding="utf-8"))["state"] or "unconfirmed"
        try:
            rows: list[JobResult | None] = json.loads(checked_path(batch / RESULTS).read_text(encoding="utf-8"))
        except (FileNotFoundError, json.JSONDecodeError):
            rows = []
        by_document = {
            row["document"]["source"]: row for row in rows if row and row.get("document", {}).get("source")
        }

        missing = set(manifest) - by_document.keys()
        if state != "success" or missing:
            issues.append({
                "run_id": batch.name,
                "state": state,
                "message": f"{len(missing)} documents without a result" if missing else "",
            })
        for document in manifest:
            if document in by_document:
                results.append(by_document[document])
            else:
                results.append({
                    "document": {"source": document},
                    "job_id": None,
                    "status": NOT_DISPATCHED if state == "not dispatched" else OUTCOME_UNKNOWN,
                    "output_path": None,
                    "date_done": None,
                    "error": None,
                })
    return results, issues


def render_results_html(
    source: str,
    destination: str,
    language: str,
    results: Iterable[JobResult | None],
    batch_issues: Iterable[dict[str, str]] = (),
) -> str:
    """Render the run summary page.

    :param source: Source directory for the run.
    :type source: str
    :param destination: Destination directory for the run.
    :type destination: str
    :param language: OCR language code, or an empty string for automatic selection.
    :type language: str
    :param results: Job results with ``job_id``, ``status``, ``output_path``,
        ``date_done`` and ``error`` keys; ``None`` entries are ignored.
    :type results: Iterable[JobResult | None]
    :param batch_issues: Child runs with failed, missing, or unresolved outcomes.
    :type batch_issues: Iterable[dict[str, str]]
    :returns: The rendered HTML document.
    :rtype: str
    """
    jobs = [job for job in results if job is not None]
    published = [job for job in jobs if job["status"] == PUBLISHED]
    skipped = [job for job in jobs if job["status"] == PDF_ALREADY_EXISTS]
    unresolved = [job for job in jobs if job["status"] in {OUTCOME_UNKNOWN, NOT_DISPATCHED}]
    failed = [
        job for job in jobs
        if job["status"] not in SUCCESSFUL_RESULTS | {OUTCOME_UNKNOWN, NOT_DISPATCHED}
    ]
    return render(
        "pdf_creation/results.html",
        source=source,
        destination=destination,
        language=language,
        total=len(jobs),
        published=published,
        skipped=skipped,
        failed=failed,
        unresolved=unresolved,
        batch_issues=list(batch_issues),
    )
