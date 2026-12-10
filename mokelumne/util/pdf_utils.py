"""Utilities and Airflow integrations for PDF creation."""

import hashlib
import json
import re
import shutil
from collections.abc import Iterable
from datetime import timedelta
from http import HTTPStatus
from pathlib import Path
from time import time
from typing import Any, cast

from airflow.exceptions import AirflowException
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.http.sensors.http import HttpSensor
from airflow.sdk import Context, PokeReturnValue
from airflow.sdk.configuration import conf
from airflow.sdk.exceptions import AirflowSensorTimeout
from celery.states import ALL_STATES, READY_STATES
import pyvips  # type: ignore[import-untyped]
from requests import Response

from mokelumne.providers.alma.hooks.alma import AlmaHook
from mokelumne.util import marc, observability, storage

QUIABO_CONN_ID = "quiabo_default"
DEFAULT_OCR_LANGUAGES = "eng+spa+fra+ita+deu"
IMAGE_EXTENSIONS = {".tif", ".tiff", ".jpg", ".jpeg"}
MAX_DOCUMENT_IMAGES = 99_999_999
MM_PER_INCH = 25.4
JOB_RECORD = ".ocr-job.json"

DocumentWorkItem = dict[str, str]


class DocumentStatus(dict[str, object]):
    """XCom arguments describing a document's processing status."""
    ERROR_OCR_JOB_UNSUCCESSFUL = "OCR_JOB_FAILED"
    ERROR_PDF_INVALID = "PDF_VALIDATION_FAILED"
    ERROR_PROCESSING = "PROCESSING_FAILED"
    ERROR_PUBLISHING = "PUBLISH_FAILED"
    PDF_ALREADY_EXISTS = "PDF_ALREADY_EXISTS"
    PUBLISHED = "PUBLISHED"

    def __init__(
        self,
        document: DocumentWorkItem,
        status: str,
        job_id: str | None = None,
        output_path: Path | None = None,
        date_done: str | None = None,
        error: str | None = None,
    ) -> None:
        """Build the common XCom key and serializable status value.

        :param document: Document being processed.
        :param status: Processing status code.
        :param job_id: Quiabo job identifier, if submitted.
        :param output_path: Publication path on success or an existing PDF;
            otherwise, the internal output path reported by Quiabo, if any.
        :param date_done: Processing completion timestamp.
        :param error: Processing failure details, if any.
        """
        super().__init__(
            key="document_status",
            value={
                "document": document,
                "job_id": job_id,
                "status": status,
                "output_path": str(output_path) if output_path is not None else None,
                "date_done": date_done,
                "error": error,
            },
        )


def normalize_results(results: dict | Iterable[dict] | None) -> list[dict]:
    """Normalize mapped document results to a list.

    This works around a bug (fixed in Airflow 3.4.0) whereby tasks mapped over a one-element
    input return a single scalar output rather than a list with one item. See:
    - https://airflow.apache.org/docs/apache-airflow/3.4.0/release_notes.html#airflow-3-4-0-2026-11-06
    - https://github.com/apache/airflow/pull/69075

    :param results: A singleton result, iterable of results, or no results.
    :returns: Document results as a list.
    """
    return [results] if isinstance(results, dict) else list(results or [])


def validate_source_structure(source_path: Path) -> None:
    """Validate the source directory structure for PDF creation."""

    discover_documents(source_path)


def validate_pdf(pdf_path: Path, sha256_hash: str) -> tuple[bool, str | None]:
    """Validate a PDF file and return a tuple of (is_valid, error_message)."""
    try:
        if not pdf_path.exists():
            raise FileNotFoundError(f"PDF file does not exist: {pdf_path}")

        if not pdf_path.is_file():
            raise ValueError(f"PDF path is not a file: {pdf_path}")

        actual_hash = hashlib.sha256(pdf_path.read_bytes()).hexdigest()

        if actual_hash != sha256_hash:
            raise ValueError(
                f"PDF hash mismatch for {pdf_path}: "
                f"expected {sha256_hash}, got {actual_hash}"
            )
    except (OSError, ValueError) as e:
        return False, str(e)

    return True, None


def publish_pdf(pdf_path: Path, destination_path: Path) -> Path:
    """Move a valid pdf to a destination directory and return the new path."""

    published_path = destination_path / pdf_path.name

    # Move the PDF to the destination, overwriting if it already exists.
    # Questions: do we want to overwrite existing files?
    # Also, should we use a `.part` extension during the move to avoid false positives?
    shutil.move(pdf_path, published_path)

    return published_path


def discover_documents(source_path: Path) -> list[DocumentWorkItem]:
    """Build work items for document subdirectories in the source directory."""

    documents = []
    for path in sorted(source_path.iterdir()):
        if path.is_file() and path.suffix.lower() in IMAGE_EXTENSIONS:
            raise ValueError(f"Source directory contains TIFF/JPEG files: {source_path}")
        if path.is_symlink():
            raise ValueError(f"Symlink in source directory: {path}")
        if not path.is_dir():
            continue
        has_images = False
        for entry in path.iterdir():
            if entry.is_symlink():
                raise ValueError(f"Symlink in document directory: {entry}")
            if entry.is_file() and entry.suffix.lower() in IMAGE_EXTENSIONS:
                has_images = True
            if entry.is_dir() and any(
                item.is_file() and item.suffix.lower() in IMAGE_EXTENSIONS
                for item in entry.iterdir()
            ):
                raise ValueError(f"Document directory contains nested TIFF/JPEG directories: {path}")
        if has_images:
            documents.append({"source": str(path), "output": f"{path.name}.pdf"})
    if not documents:
        raise ValueError(f"No TIFF/JPEG document directories found: {source_path}")
    return documents


def output_exists(destination_path: Path, output_filename: str) -> bool:
    """Return whether the expected output PDF already exists."""

    output_path = destination_path / output_filename

    if output_path.is_file():
        return True

    if not output_path.exists():
        return False

    raise FileExistsError(
        f"Output path exists and is not a regular file: {output_path}"
    )


def prepare_workspace(run_path: Path, document_name: str) -> Path:
    """Create and return a clean workspace for a document."""

    workspace_path = run_path / document_name

    if workspace_path.resolve() != workspace_path.absolute():
        raise ValueError(f"Unsafe workspace path: {workspace_path}")
    if workspace_path.exists():
        record = workspace_path / JOB_RECORD
        if record.exists() and not job_finished(record):
            raise ValueError(f"Workspace has an outstanding OCR submission: {workspace_path}")
        shutil.rmtree(workspace_path)

    workspace_path.mkdir(parents=True)

    return workspace_path


def _source_images(source_path: Path) -> list[Path]:
    """Return TIFF/JPEG source images in page order."""

    return sorted(
        path
        for path in source_path.iterdir()
        if (
            not path.is_symlink() and path.is_file()
            and not path.name.startswith(".")
            and path.suffix.lower() in IMAGE_EXTENSIONS
        )
    )


def _prepare_image(source_path: Path, output_path: Path, max_resolution: int) -> None:
    """Normalize a source image to TIFF for OCR."""

    image = pyvips.Image.new_from_file(
        str(source_path),
        access="sequential",
    )

    resolution = image.xres * MM_PER_INCH
    target_xres = image.xres
    target_yres = image.yres

    if resolution > max_resolution:
        scale = max_resolution / resolution
        image = image.resize(scale)
        target_xres = max_resolution / MM_PER_INCH
        target_yres = max_resolution / MM_PER_INCH

    image.tiffsave(
        str(output_path),
        compression="lzw",
        xres=target_xres,
        yres=target_yres,
    )


def prepare_images(source_path: Path, workspace_path: Path, max_resolution: int) -> Path:
    """Prepare source images for OCR and return the Tesseract file list path."""

    source_images = _source_images(source_path)

    if len(source_images) > MAX_DOCUMENT_IMAGES:
        raise ValueError(
            f"Document contains {len(source_images):,} images "
            f"(maximum allowed: {MAX_DOCUMENT_IMAGES:,})"
        )

    prepared_images = []

    for sequence, source_image in enumerate(source_images, start=1):
        output_path = workspace_path / f"{sequence:08}.tif"

        _prepare_image(source_image, output_path, max_resolution)

        prepared_images.append(output_path)

    file_list_path = workspace_path / "filelist.txt"

    file_list_path.write_text(
        "".join(f"{path}\n" for path in prepared_images),
        encoding="utf-8",
    )

    return file_list_path


def extract_mms_id(document_name: str) -> str | None:
    """Return an Alma MMS ID from a document name when present."""

    mms_id_match = r'9\d{17}'
    match = re.match(mms_id_match, document_name)

    if match:
        return match.group(0)

    return None


def determine_language(
    requested_language: str,
    document_name: str,
) -> str:
    """Determine the Tesseract language codes for a document."""

    fallback_language = requested_language if requested_language else DEFAULT_OCR_LANGUAGES

    mms_id = extract_mms_id(document_name)

    if not mms_id:
        return fallback_language

    record_xml = AlmaHook().get_record_by_mms_id(mms_id)
    language = marc.derive_tesseract_codes_from_marc(record_xml)

    if not language:
        return fallback_language

    return language


def get_ocr_languages() -> list[str]:
    """Fetch the Tesseract languages currently available in Quiabo.

    :returns: Installed Tesseract language codes.
    :rtype: list[str]
    """
    response = HttpHook(
        method="GET", http_conn_id=QUIABO_CONN_ID,
    ).run(endpoint="/languages", extra_options={"check_response": False})
    if response.status_code != HTTPStatus.OK:
        raise AirflowException(f"Quiabo language lookup returned HTTP {response.status_code}")
    try:
        payload = response.json()
    except ValueError as error:
        raise AirflowException("Quiabo returned an invalid language list") from error
    available = payload.get("languages") if isinstance(payload, dict) else None
    if not isinstance(available, list) or not all(isinstance(code, str) for code in available):
        raise AirflowException("Quiabo returned an invalid language list")
    return available


def job_finished(record: Path) -> bool:
    """Confirm an OCR submission finished before removing its workspace."""
    data = json.loads(record.read_text(encoding="utf-8") or "{}")
    if data.get("finished"):
        return True
    if not data.get("endpoint"):
        return False
    response = HttpHook(method="GET", http_conn_id=QUIABO_CONN_ID).run(
        endpoint=data["endpoint"], extra_options={"timeout": 30},
    )
    if response.json()["status"] not in READY_STATES:
        return False
    storage.atomic_write_text(record, json.dumps(dict(data, finished=True)))
    return True


class SubmitOcrJobOperator(HttpOperator):
    """Submit prepared document images to Quiabo and return the polling endpoint."""

    template_fields = (
        *HttpOperator.template_fields,
        "document", "language", "file_list_path", "available_languages",
    )

    def __init__(
        self,
        *,
        document: dict[str, str],
        language: str,
        file_list_path: str,
        available_languages: list[str],
        http_conn_id: str = QUIABO_CONN_ID,
        **kwargs: Any,
    ) -> None:
        """Configure submission without performing runtime work.

        The document is passed in, but not actually used by this code,
        so that it's available for templating (e.g. via map_index_template).

        :param document: Document to process.
        :type document: dict[str, str]
        :param language: Tesseract language codes separated by plus signs.
        :type language: str
        :param file_list_path: Path to the prepared Tesseract file list.
        :type file_list_path: str
        :param available_languages: Language codes available for this Dag run.
        :type available_languages: list[str]
        :param http_conn_id: Airflow connection for Quiabo.
        :type http_conn_id: str
        :param **kwargs: Additional Airflow operator arguments.
        :type **kwargs: Any
        """
        super().__init__(
            method="POST", endpoint="/jobs", http_conn_id=http_conn_id,
            deferrable=False, **kwargs,
        )
        self.extra_options = dict(self.extra_options, check_response=False)
        self.document = document
        self.language = language
        self.file_list_path = file_list_path
        self.available_languages = available_languages

    def request_payload(self) -> dict[str, object]:
        """Build the submission body from the rendered inputs.

        :returns: Quiabo job submission arguments.
        """
        return {
            "filelist": self.file_list_path,
            "languages": self.language.split("+"),
        }

    def execute(self, context: Context) -> str:
        """Submit the JSON payload using the inherited HTTP machinery.

        :param context: Airflow task execution context.
        :type context: Context
        :returns: Endpoint for polling the submitted job.
        :rtype: str
        """
        payload = self.request_payload()
        requested = cast(list[str], payload["languages"])
        missing = sorted(set(requested).difference(self.available_languages))
        if missing:
            raise AirflowException(f"OCR languages unavailable in Quiabo: {', '.join(missing)}")
        payload["correlation_id"] = observability.task_instance_correlation_id(
            ti=context["ti"],
            instance_name=conf.get("api", "instance_name", fallback="mokelumne"),
        )
        self.request_kwargs["json"] = payload
        record = Path(self.file_list_path).parent / JOB_RECORD
        # Record intent before POST. A lost reply can leave a live job with an unknown ID.
        try:
            record.touch(exist_ok=False)
        except FileExistsError:
            previous = json.loads(record.read_text(encoding="utf-8") or "{}")
            if previous.get("endpoint"):
                return str(previous["endpoint"])
            raise AirflowException(f"Previous OCR submission is unconfirmed: {record}") from None
        submitted = time()
        endpoint = cast(str, super().execute(context))
        data = {"submitted": submitted, "endpoint": endpoint}
        storage.atomic_write_text(record, json.dumps(data))
        return endpoint

    def process_response(self, context: Context, response: Any) -> str:
        """Validate Quiabo's submission response and extract its polling endpoint.

        :param context: Airflow task execution context.
        :type context: Context
        :param response: HTTP response from Quiabo.
        :type response: Any
        :returns: Endpoint for polling the submitted job.
        :rtype: str
        """
        if response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY:
            # Quiabo rejects validation errors before queueing a job.
            (Path(self.file_list_path).parent / JOB_RECORD).unlink(missing_ok=True)
        if response.status_code != HTTPStatus.ACCEPTED:
            raise AirflowException(
                f"Quiabo returned an invalid job submission response (HTTP {response.status_code})"
            )
        payload = response.json()
        if not (
            isinstance(payload, dict)
            and isinstance(payload.get("job_id"), str)
            and isinstance(payload.get("job_status"), str)
            and payload.get("status") == "PENDING"
        ):
            raise AirflowException("Quiabo returned an invalid job submission response")
        self.log.info("Job submission accepted: %s", payload)
        return cast(str, payload["job_status"])


class OcrJobSensor(HttpSensor):
    """Poll a Quiabo job until it finishes and return its final payload."""

    template_fields = (
        *HttpSensor.template_fields, "document", "max_poll_interval", "max_total_poll_time",
        "file_list_path",
    )

    def __init__(
        self,
        *,
        endpoint: str,
        document: dict[str, str],
        max_poll_interval: int | str = 1,
        max_total_poll_time: int | str = 2,
        file_list_path: str | None = None,
        http_conn_id: str = QUIABO_CONN_ID,
        **kwargs: Any,
    ) -> None:
        """Configure rescheduled polling with exponential backoff.

        :param endpoint: Job status endpoint returned by submission.
        :type endpoint: str
        :param document: Document associated with the job, used for mapped task labels.
        :type document: dict[str, str]
        :param max_poll_interval: Maximum interval between polls, in hours.
        :type max_poll_interval: int | str
        :param max_total_poll_time: Maximum polling duration, in days.
        :type max_total_poll_time: int | str
        :param file_list_path: Prepared image list next to the durable submission record.
        :type file_list_path: str | None
        :param http_conn_id: Airflow connection for Quiabo.
        :type http_conn_id: str
        :param **kwargs: Additional Airflow sensor arguments.
        :type **kwargs: Any
        """
        super().__init__(
            endpoint=endpoint, http_conn_id=http_conn_id,
            response_check=self.check_job_completion,
            mode="reschedule", deferrable=False,
            poke_interval=15, exponential_backoff=True, **kwargs,
        )
        self.document = document
        self.max_poll_interval = max_poll_interval
        self.max_total_poll_time = max_total_poll_time
        self.file_list_path = file_list_path

    def pre_execute(self, context: Context) -> None:
        """Apply rendered polling limits before each execution.

        :param context: Airflow task execution context.
        :type context: Context
        """
        self.max_wait = timedelta(hours=int(self.max_poll_interval))
        days = int(self.max_total_poll_time)
        if days not in (1, 2):
            raise ValueError("max_total_poll_time must be one or two days")
        self.timeout = timedelta(days=days).total_seconds()
        if self.file_list_path:
            record = Path(self.file_list_path).parent / JOB_RECORD
            submitted = json.loads(record.read_text(encoding="utf-8"))["submitted"]
            remaining = submitted + self.timeout - time()
            if remaining <= 0:
                raise AirflowSensorTimeout("OCR job exceeded its polling deadline since submission")
            self.max_wait = min(self.max_wait, timedelta(seconds=remaining))
        super().pre_execute(context)

    def poke(self, context: Context) -> bool | PokeReturnValue:
        """Remember confirmed completion so retention survives Quiabo result expiry."""
        result = super().poke(context)
        if result and self.file_list_path:
            record = Path(self.file_list_path).parent / JOB_RECORD
            data = json.loads(record.read_text(encoding="utf-8"))
            storage.atomic_write_text(record, json.dumps(dict(data, finished=True)))
        return result

    @staticmethod
    def check_job_completion(response: Response) -> PokeReturnValue:
        """Recognize terminal Celery states and preserve the final job payload.

        :param response: HTTP response from the job status endpoint.
        :returns: Completion state and the final payload when the job is done.
        """
        payload = response.json()
        status = payload.get("status")
        if status not in ALL_STATES:
            raise ValueError(f"Unexpected job status: {status}")
        done = status in READY_STATES
        return PokeReturnValue(is_done=done, xcom_value=payload if done else None)
