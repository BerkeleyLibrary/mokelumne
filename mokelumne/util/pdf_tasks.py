"""Task group shared by the PDF creation Dags."""

import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import cast

from airflow.sdk import XComArg, get_current_context, task, task_group
from airflow.sdk.exceptions import AirflowFailException, AirflowSkipException
from airflow.sdk.types import RuntimeTaskInstanceProtocol

from mokelumne.util import pdf_batch, pdf_batch_ocr, pdf_report, pdf_utils

logger = logging.getLogger(__name__)

TASKFLOW_DOCUMENT_INDEX = (
    "{{ task.op_kwargs['document']['source'].rstrip('/').rsplit('/', 1)[-1] | pprint }}"
)
HTTP_DOCUMENT_INDEX = "{{ task.document['source'].rstrip('/').rsplit('/', 1)[-1] | pprint }}"


def task_id(output: XComArg) -> str:
    """Get the fully qualified task ID for a single task's output."""
    operator, _ = next(output.iter_references())
    return operator.task_id


def push_document_status(ti: RuntimeTaskInstanceProtocol, status: pdf_utils.DocumentStatus) -> None:
    """Record a document outcome in the task instance's XCom."""
    ti.xcom_push(key=cast(str, status["key"]), value=status["value"])


@task_group
def process_document(  # pylint: disable=too-many-locals
    document: pdf_utils.DocumentWorkItem, run_path: str, destination: str,
    available_languages: list[str], batch: dict | None = None,
):
    """Process a single document directory into a PDF using Quiabo."""

    @task(map_index_template=TASKFLOW_DOCUMENT_INDEX)
    def check_if_processed(
        document: pdf_utils.DocumentWorkItem,
        destination: str,
        ti: RuntimeTaskInstanceProtocol | None = None,
    ) -> None:
        """Skip documents whose destination PDF already exists."""
        ti = ti or get_current_context()["ti"]
        destination_path = Path(destination)
        if batch is not None:
            pdf_batch.canonical(destination_path / document["output"])
        if pdf_utils.output_exists(destination_path, document["output"]):
            existing_filepath = destination_path / document["output"]
            push_document_status(
                ti, pdf_utils.DocumentStatus(
                    document=document,
                    status=pdf_utils.DocumentStatus.PDF_ALREADY_EXISTS,
                    output_path=existing_filepath,
                )
            )
            raise AirflowSkipException(
                f"Skipping document because output PDF already exists: {existing_filepath}"
            )

    @task(map_index_template=TASKFLOW_DOCUMENT_INDEX)
    def prepare_workspace(document: pdf_utils.DocumentWorkItem, run_path: str) -> str:
        """Create the document workspace and return its path."""
        name = Path(document["source"]).name
        if batch is None:
            workspace_path = pdf_utils.prepare_workspace(Path(run_path), name)
        else:
            workspace_path = pdf_batch.canonical(Path(run_path) / pdf_batch.path_component(name))
            workspace_path.mkdir(parents=True, exist_ok=True)
        logger.info("Prepared document workspace: %s", workspace_path)
        return str(workspace_path)

    @task(map_index_template=TASKFLOW_DOCUMENT_INDEX)
    def determine_language(document: pdf_utils.DocumentWorkItem, language: str) -> str:
        """Determine the document's OCR languages."""
        language = pdf_utils.determine_language(language, Path(document["source"]).name)
        logger.info("Using OCR language(s): %s", language)
        return language

    @task(map_index_template=TASKFLOW_DOCUMENT_INDEX)
    def prepare_images(
        document: pdf_utils.DocumentWorkItem,
        workspace_path: str,
        max_resolution: int,
    ) -> str:
        """Prepare derivative images and return the Tesseract file list path."""
        if batch is not None:
            target = pdf_batch.canonical(Path(workspace_path))
            if pdf_batch_ocr.receipt_path(target).exists():
                return str(pdf_batch.canonical(target / "filelist.txt"))
            source = pdf_batch.canonical(Path(document["source"]))
            for entry in (*source.iterdir(), *target.iterdir()):
                if entry.is_symlink():
                    raise ValueError("Unexpected symlink in a PDF document workspace or source.")
        file_list_path = pdf_utils.prepare_images(
            Path(document["source"]), Path(workspace_path), max_resolution,
        )
        logger.info("Prepared Tesseract file list: %s", file_list_path)
        return str(file_list_path)

    @task(map_index_template=TASKFLOW_DOCUMENT_INDEX)
    def check_job_status(
        document: pdf_utils.DocumentWorkItem,
        job: dict,
        ti: RuntimeTaskInstanceProtocol | None = None,
    ) -> dict:
        """Fail unsuccessful OCR jobs and return successful jobs with a completion time."""

        ti = ti or get_current_context()["ti"]
        if "SUCCESS" != (status := job.get("status", "UNKNOWN")):
            job_id = job.get("id", "UNKNOWN")
            result = job.get("result", "UNKNOWN") if batch is None else "See the Quiabo job status."
            errmsg = f"Job '{job_id}' {status}: {result}"
            push_document_status(
                ti, pdf_utils.DocumentStatus(
                    document=document,
                    status=pdf_utils.DocumentStatus.ERROR_OCR_JOB_UNSUCCESSFUL,
                    job_id=job_id,
                    error=errmsg,
                )
            )
            raise AirflowFailException(errmsg)

        return job | {"date_done": job.get("date_done") or datetime.now(timezone.utc).isoformat()}

    @task(map_index_template=TASKFLOW_DOCUMENT_INDEX)
    def validate_pdf(
        document: pdf_utils.DocumentWorkItem,
        job: dict,
        ti: RuntimeTaskInstanceProtocol | None = None,
        workspace_path: str | None = None,
    ) -> dict:
        """Validate the generated PDF before allowing publication."""
        ti = ti or get_current_context()["ti"]
        output_path = Path(job["result"]["output_path"])
        if workspace_path is not None and (
            pdf_batch.canonical(output_path).parent != pdf_batch.canonical(Path(workspace_path))
        ):
            raise AirflowFailException("Quiabo returned a PDF outside the document workspace.")
        valid, errmsg = pdf_utils.validate_pdf(output_path, job["result"]["sha256"])
        if not valid:
            push_document_status(
                ti, pdf_utils.DocumentStatus(
                    document=document,
                    status=pdf_utils.DocumentStatus.ERROR_PDF_INVALID,
                    job_id=job.get("id", "UNKNOWN"),
                    date_done=job["date_done"],
                    output_path=output_path,
                    error=errmsg,
                )
            )
            raise AirflowFailException(errmsg)

        return job

    @task(map_index_template=TASKFLOW_DOCUMENT_INDEX)
    def publish_pdf(
        document: pdf_utils.DocumentWorkItem,
        job: dict,
        destination: str,
        ti: RuntimeTaskInstanceProtocol | None = None,
    ) -> dict:
        """Move a validated PDF to its destination and record publication status."""
        ti = ti or get_current_context()["ti"]
        output_path = Path(job["result"]["output_path"])
        status = pdf_utils.DocumentStatus.PUBLISHED
        try:
            if batch is None:
                published_path = pdf_utils.publish_pdf(output_path, Path(destination))
            else:
                published_path = Path(destination) / document["output"]
                if not pdf_batch.publish_pdf(output_path, published_path):
                    status = pdf_utils.DocumentStatus.PDF_ALREADY_EXISTS
        except (OSError, ValueError) as e:
            push_document_status(
                ti, pdf_utils.DocumentStatus(
                    document=document,
                    status=pdf_utils.DocumentStatus.ERROR_PUBLISHING,
                    job_id=job.get("id", "UNKNOWN"),
                    date_done=job["date_done"],
                    output_path=output_path,
                    error=str(e),
                )
            )
            raise AirflowFailException(e) from e

        logger.info("Published PDF: %s", published_path)
        push_document_status(
            ti, pdf_utils.DocumentStatus(
                document=document,
                status=status,
                job_id=job.get("id", "UNKNOWN"),
                date_done=job["date_done"],
                output_path=published_path,
            )
        )
        return document

    @task(map_index_template=TASKFLOW_DOCUMENT_INDEX, trigger_rule="all_done")
    def return_document_status(
        document: pdf_utils.DocumentWorkItem,
        ti: RuntimeTaskInstanceProtocol | None = None,
    ) -> dict:
        """Return a standardized pdf_utils.DocumentStatus summary for the doc
        Handles skips, exceptions, and success-cases."""

        ti = ti or get_current_context()["ti"]
        detected_language = ti.xcom_pull(
            task_ids=task_id(language),
            key="return_value",
            map_indexes=ti.map_index,
        )

        for stage in (published_doc, validated_job, successful_job, processed_check):
            status = ti.xcom_pull(
                task_ids=task_id(stage),
                key="document_status",
                map_indexes=ti.map_index,
            )
            if status is not None:
                return cast(dict, status) | {"language": detected_language}

        status_code = pdf_utils.DocumentStatus.ERROR_PROCESSING
        error = "Processing ended without a recorded status; see task logs."
        if batch is not None:
            prepared = ti.xcom_pull(task_ids=task_id(workspace), map_indexes=ti.map_index)
            if prepared:
                receipt = pdf_batch_ocr.receipt_path(Path(prepared))
                if receipt.exists() and "job_id" not in pdf_batch.read_json(receipt):
                    status_code = pdf_report.UNKNOWN
                    error = "The Quiabo submission could not be confirmed."
        result = pdf_batch.document_result(document, status_code, error)
        return dict(result) | {
            "date_done": datetime.now(timezone.utc).isoformat(), "language": detected_language,
        }

    processed_check = check_if_processed(
        document=document,
        destination=destination,
    )
    workspace = prepare_workspace(document=document, run_path=run_path)
    language = determine_language(
        document=document, language="{{ params.language }}" if batch is None else batch["language"],
    )
    image_task = prepare_images
    if batch is not None:
        image_task = prepare_images.override(execution_timeout=timedelta(hours=2))
    file_list = image_task(
        document=document,
        workspace_path=cast(str, workspace),
        max_resolution=(
            cast(int, "{{ params.max_resolution }}") if batch is None else batch["max_resolution"]
        ),
    )
    processed_check >> [workspace, language]
    submission = (
        pdf_utils.SubmitOcrJobOperator if batch is None else pdf_batch_ocr.BatchSubmitOcrJobOperator
    )
    submitted_job = submission(
        task_id="submit_ocr_job",
        map_index_template=HTTP_DOCUMENT_INDEX,
        document=document,
        language=cast(str, language),
        file_list_path=cast(str, file_list),
        available_languages=available_languages,
    )
    sensor = pdf_utils.OcrJobSensor if batch is None else pdf_batch_ocr.BatchOcrJobSensor
    sensor_options = {} if batch is None else {
        "max_total_poll_time": batch["max_total_poll_time"], "file_list_path": file_list,
    }
    completed_job = sensor(
        task_id="await_job_completion",
        map_index_template=HTTP_DOCUMENT_INDEX,
        document=document,
        job=cast(dict, submitted_job.output),
        timeout_scaling_factor=(
            "{{ params.timeout_scaling_factor }}"
            if batch is None else batch["timeout_scaling_factor"]
        ),
        **sensor_options,
    )
    successful_job = check_job_status(document=document, job=cast(dict, completed_job.output))
    validated_job = validate_pdf(
        document=document,
        job=cast(dict, successful_job),
        workspace_path=None if batch is None else cast(str, workspace),
    )
    published_doc = publish_pdf(
        document=document,
        job=cast(dict, validated_job),
        destination=destination,
    )
    document_status = return_document_status(document=document)

    [language, file_list, published_doc] >> document_status

    return document_status
