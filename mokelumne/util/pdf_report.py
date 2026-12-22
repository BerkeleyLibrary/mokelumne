"""Build the static HTML summary for the ``pdf_creation`` Dag."""

from collections.abc import Iterable
from typing import NotRequired, TypedDict

from mokelumne.templates import render

PUBLISHED = "PUBLISHED"
PDF_ALREADY_EXISTS = "PDF_ALREADY_EXISTS"
OCR_SUCCESS = "SUCCESS"

class FinishedOcrJob(TypedDict):
    """Final status payload from the Quiabo job endpoint."""

    status: str
    id: NotRequired[str]
    result: NotRequired[object]
    date_done: NotRequired[str | None]


class FailureDetail(TypedDict):
    """Exception details and Airflow log link for a failed processing task."""

    task_id: str
    exception: str
    log_url: str


class JobResult(TypedDict):
    """One normalized row in the PDF creation report."""

    document: NotRequired[dict[str, str]]
    job_id: str | None
    status: str
    output_path: str | None
    date_done: str | None
    error: str | None
    language: str | None
    failure_details: NotRequired[list[FailureDetail]]


def categorize_results(
    results: Iterable[JobResult | None],
) -> dict[str, list[JobResult]]:
    """Categorize document results as published, skipped, or failed."""
    jobs = [job for job in results if job is not None]

    return {
        "published": [job for job in jobs if job["status"] == PUBLISHED],
        "skipped": [job for job in jobs if job["status"] == PDF_ALREADY_EXISTS],
        "failed": [
            job for job in jobs
            if job["status"] not in {PUBLISHED, PDF_ALREADY_EXISTS}
        ],
    }


class ResultCounts(TypedDict):
    """High-level counts of document processing outcomes."""

    total: int
    published: int
    skipped: int
    failed: int


def _count_categories(
    categories: dict[str, list[JobResult]],
) -> ResultCounts:
    """Count documents in each result category."""
    return {
        "total": sum(len(jobs) for jobs in categories.values()),
        "published": len(categories["published"]),
        "skipped": len(categories["skipped"]),
        "failed": len(categories["failed"]),
    }


def count_results(results: Iterable[JobResult | None]) -> ResultCounts:
    """Count published, skipped, and failed documents."""
    return _count_categories(categorize_results(results))


def render_results_html(  # pylint: disable=too-many-arguments
    source: str,
    destination: str,
    language: str,
    results: Iterable[JobResult | None] | None,
    *,
    summary_only: bool = False,
    report_url: str | None = None,
) -> str:
    """Render the PDF creation report or completion email.

    :param source: Source directory for the run.
    :type source: str
    :param destination: Destination directory for the run.
    :type destination: str
    :param language: OCR language code, or an empty string for automatic selection.
    :type language: str
    :param results: Job results with ``job_id``, ``status``, ``output_path``,
        ``date_done``, ``error`` and ``language`` keys. A document identifies
        failures without a recorded processing status; ``None`` entries are ignored.
        If results itself is None, processing results are unavailable.
    :type results: Iterable[JobResult | None] | None
    :param summary_only: Omit individual document details when true.
    :type summary_only: bool
    :param report_url: Optional URL for accessing the run results in Mokelumne.
    :type report_url: str | None
    :returns: The rendered HTML document.
    :rtype: str
    """
    categories = categorize_results(results or [])

    return render(
        "pdf_creation/results.html",
        source=source,
        destination=destination,
        language=language,
        counts=_count_categories(categories) if results is not None else None,
        summary_only=summary_only,
        report_url=report_url,
        **categories,
    )
