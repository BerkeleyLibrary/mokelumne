"""Build the static HTML summary for the ``pdf_creation`` Dag."""

from collections.abc import Iterable
from typing import NotRequired, TypedDict

from mokelumne.templates import render

PUBLISHED = "PUBLISHED"
PDF_ALREADY_EXISTS = "PDF_ALREADY_EXISTS"
OCR_SUCCESS = "SUCCESS"
UNKNOWN = "UNKNOWN"
NOT_STARTED = "NOT_STARTED"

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
    language: str | None
    document: NotRequired[dict[str, str]]


def render_results_html(
    source: str,
    destination: str,
    language: str,
    results: Iterable[JobResult | None],
) -> str:
    """Render the run summary page.

    :param source: Source directory for the run.
    :type source: str
    :param destination: Destination directory for the run.
    :type destination: str
    :param language: OCR language code, or an empty string for automatic selection.
    :type language: str
    :param results: Job results with ``job_id``, ``status``, ``output_path``,
        ``date_done``, ``error`` and ``language`` keys; ``None`` entries are ignored.
    :type results: Iterable[JobResult | None]
    :returns: The rendered HTML document.
    :rtype: str
    """
    jobs = [job for job in results if job is not None]
    published = [job for job in jobs if job["status"] == PUBLISHED]
    skipped = [job for job in jobs if job["status"] == PDF_ALREADY_EXISTS]
    failed = [
        job for job in jobs
        if job["status"] not in {PUBLISHED, PDF_ALREADY_EXISTS, UNKNOWN, NOT_STARTED}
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
        unknown=[job for job in jobs if job["status"] == UNKNOWN],
        not_started=[job for job in jobs if job["status"] == NOT_STARTED],
    )
