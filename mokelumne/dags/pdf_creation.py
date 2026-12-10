"""DAG for creating searchable PDFs from directories of source images."""

import json
import logging
import os
from collections.abc import Collection
from datetime import datetime, timezone
from pathlib import Path
from typing import cast

from airflow.sdk import Param, TaskInstance, Variable, XComArg, dag, get_current_context, task, task_group
from airflow.sdk.configuration import conf
from airflow.sdk.exceptions import AirflowFailException, AirflowSkipException

from mokelumne.plugins.static_files.helpers import static_files_run_dir
from mokelumne.util import params, pdf_report, pdf_utils, storage
from mokelumne.util.file_transfer import build_volume_path
from mokelumne.util.pdf_batch_dispatch import BATCH_RUN_TIMEOUT, DispatchPdfBatches
from mokelumne.util.pdf_batch_files import (
    BATCH_DAG_ID, PARENT_DAG_ID, PROCESSING, RESULTS, checked_path, child_run_id,
    parent_directory, read_batch, write_batches, write_text,
)
from mokelumne.util.pdf_creation_cleanup_utils import (
    ocr_jobs_finished, remove_run_directory, validate_cleanup_directory,
)

logger = logging.getLogger(__name__)

SHOW_FIXTURES = os.getenv("AIRFLOW_VAR_EXPOSE_PDF_CREATION_E2E_FIXTURES", "").lower() in {
    "true", "1", "t", "y", "yes",
}
VALID_PDF_VOLUMES = storage.get_assets_volumes(include_fixtures=SHOW_FIXTURES)
BATCH_SIZE_LIMIT = min(200, conf.getint("core", "max_map_length"))
BATCH_ACCESS: dict[str, Collection[str]] = {"PDF Batch Dispatcher": {"can_read", "can_edit"}}

PROCESSING_PARAMS = {
    "source_volume": params.configurable_param(
        "pdf_creation_source_volume_",
        default=VALID_PDF_VOLUMES[0],
        type="string",
        title="Source volume",
        description="Root source volume containing the document subdirectories to process.",
        enum=VALID_PDF_VOLUMES,
    ),
    "source_subdirectory": params.configurable_param(
        "pdf_creation_source_subdirectory_",
        default="",
        type="string",
        title="Source subdirectory",
        description="Relative path within the source volume containing the document subdirectories. Do not include leading or final '/'.",
    ),
    "destination_volume": params.configurable_param(
        "pdf_creation_destination_volume_",
        default=VALID_PDF_VOLUMES[1],
        type="string",
        title="Destintation volume",
        description="Destination volume where the generated PDFs will be saved.",
        enum=VALID_PDF_VOLUMES,
    ),
    "destination_subdirectory": params.configurable_param(
        "pdf_creation_destination_subdirectory_",
        default="",
        type="string",
        title="Destination subdirectory",
        description="Relative path within the destination volume where the generated PDFs will be saved. Do not include leading or final '/'.",
    ),
    "language": params.configurable_param(
        "pdf_creation_language_",
        default=pdf_utils.DEFAULT_OCR_LANGUAGES,
        type="string",
        minLength=0,
        title="OCR Language",
        description_md=(
            "Tesseract [language codes](https://tesseract-ocr.github.io/tessdoc/Data-Files-in-different-versions.html) "
            "to use instead of automatic language selection from an "
            "associated Alma record. Language codes should be delimited "
            "by a **+**."
        ),
    ),
    "max_poll_interval": params.configurable_param(
        "pdf_creation_max_poll_interval_",
        default=1,
        type="integer",
        minimum=1,
        maximum=3,
        title="Maximum poll interval",
        description="This is the maximum time in hours between polling attempts.",
    ),
    "max_total_poll_time": params.configurable_param(
        "pdf_creation_max_total_poll_time_",
        default=2,
        type="integer",
        minimum=1,
        maximum=2,
        title="Maximum total poll time",
        description="This is the maximum total time in days for all polling attempts.",
    ),
    "max_resolution": params.configurable_param(
        "pdf_creation_max_resolution_",
        default=200,
        type="integer",
        minimum=150,
        maximum=600,
        title="Maximum Resolution",
        description=(
            "Maximum image resolution in DPI. Images above this "
            "resolution will be downsampled."
        ),
    ),
}
PARENT_PARAMS = PROCESSING_PARAMS | {
    "cleanup_after_successful_run": params.configurable_param(
        "pdf_creation_cleanup_after_successful_run_",
        default=True,
        type="boolean",
        title="Cleanup scratch directory after run?",
        description="If true, the scratch directory will be deleted after a successful run.",
    ),
    "batch_size": Param(
        default=min(100, BATCH_SIZE_LIMIT), type="integer", minimum=1, maximum=BATCH_SIZE_LIMIT,
        title="Documents per batch",
    ),
}


@task
def build_path(volume: str, subdirectory: str) -> str:
    """Build a validated path inside a configured volume."""
    if volume not in VALID_PDF_VOLUMES:
        raise ValueError("Unknown PDF creation volume")
    root = Path(volume).resolve()
    path = build_volume_path(volume=volume, subdirectory=subdirectory).resolve()
    if not path.is_relative_to(root):
        raise ValueError(f"Path is outside the PDF creation volume: {path}")
    return str(storage.validate_path(path))


def input_paths() -> tuple[XComArg, XComArg]:
    """Build the source and destination tasks for a PDF creation DAG."""
    return (
        build_path(volume="{{ params.source_volume }}", subdirectory="{{ params.source_subdirectory }}"),
        build_path(volume="{{ params.destination_volume }}", subdirectory="{{ params.destination_subdirectory }}"),
    )


@dag(
    dag_id=BATCH_DAG_ID,
    description="Processes one batch of documents for create_pdfs",
    schedule=None,
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    dagrun_timeout=BATCH_RUN_TIMEOUT,
    render_template_as_native_obj=True,
    access_control=BATCH_ACCESS,
    tags=["dlp", "pdf", "creation"],
    params=PROCESSING_PARAMS | {
        "parent_run_id": Param(type="string", minLength=1),
        "batch_number": Param(type="integer", minimum=1),
        "manifest_file": Param(type="string", minLength=1),
    },
)
def process_pdf_batch():  # pylint: disable=too-many-locals
    """Create searchable PDFs from a parent-owned batch manifest."""

    @task
    def prepare_run_directory() -> str:
        """Validate the batch identity and its processing parameters."""
        context = get_current_context()
        run_params = context["params"]
        parent = parent_directory(Path(Variable.get("pdf_creation_scratch_base")), run_params["parent_run_id"])
        run_id = child_run_id(parent.name, run_params["batch_number"])
        if context["run_id"] != run_id:
            raise AirflowFailException("PDF batch run ID does not match the parent plan.")
        batches = checked_path(parent / "batches")
        processing = json.loads(checked_path(batches / PROCESSING).read_text(encoding="utf-8"))
        if processing != {key: run_params[key] for key in PROCESSING_PARAMS}:
            raise AirflowFailException("PDF batch parameters do not match the parent plan.")
        return str(checked_path(batches / run_id))

    @task
    def load_manifest(source: str, run_path: str) -> list[pdf_utils.DocumentWorkItem]:
        """Load work items from the validated manifest."""
        return read_batch(
            Path(run_path), get_current_context()["params"]["manifest_file"],
            Path(source), BATCH_SIZE_LIMIT,
        )

    @task
    def fetch_ocr_languages(
        documents: list[pdf_utils.DocumentWorkItem], destination: str,
    ) -> list[str]:
        """Fetch one language list for the batch when any document needs OCR."""
        destination_path = Path(destination)
        if all((destination_path / document["output"]).is_file() for document in documents):
            raise AirflowSkipException("No documents need OCR.")
        return pdf_utils.get_ocr_languages()

    @task_group
    def process_document(
        document: pdf_utils.DocumentWorkItem, run_path: str, destination: str,
        available_languages: list[str],
    ):
        """Processes a single document directory into a PDF using Quiabo"""

        # Labels mapped tasks by their document's containing directory name.
        TASKFLOW_DOCUMENT_INDEX = (
            "{{ task.op_kwargs['document']['source'].rstrip('/').rsplit('/', 1)[-1] }}"
        )
        HTTP_DOCUMENT_INDEX = (
            "{{ task.document['source'].rstrip('/').rsplit('/', 1)[-1] }}"
        )

        @task(map_index_template=TASKFLOW_DOCUMENT_INDEX)
        def check_if_processed(
            document: pdf_utils.DocumentWorkItem,
            destination: str,
            ti: TaskInstance,
        ) -> None:
            """Skip documents whose destination PDF already exists."""
            destination_path = Path(destination)
            if pdf_utils.output_exists(destination_path, document["output"]):
                existing_filepath = destination_path / document["output"]
                ti.xcom_push(
                    **pdf_utils.DocumentStatus(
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
            workspace_path = pdf_utils.prepare_workspace(
                checked_path(Path(run_path) / "documents"), Path(document["source"]).name,
            )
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
            file_list_path = pdf_utils.prepare_images(
                Path(document["source"]), Path(workspace_path), max_resolution,
            )
            logger.info("Prepared Tesseract file list: %s", file_list_path)
            return str(file_list_path)

        @task(map_index_template=TASKFLOW_DOCUMENT_INDEX)
        def check_job_status(
            document: pdf_utils.DocumentWorkItem,
            job: dict,
            ti: TaskInstance,
        ) -> dict:
            """Fail unsuccessful OCR jobs and return successful jobs with a completion time."""

            if "SUCCESS" != (status := job.get("status", "UNKNOWN")):
                job_id = job.get("id", "UNKNOWN")
                result = job.get('result', 'UNKNOWN')
                errmsg = f"Job '{job_id}' {status}: {result}"
                ti.xcom_push(
                    **pdf_utils.DocumentStatus(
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
            ti: TaskInstance,
        ) -> dict:
            """Validate the generated PDF before allowing publication."""
            output_path = Path(job["result"]["output_path"])
            valid, errmsg = pdf_utils.validate_pdf(output_path, job["result"]["sha256"])
            if not valid:
                ti.xcom_push(
                    **pdf_utils.DocumentStatus(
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
            ti: TaskInstance,
        ) -> dict:
            """Move a validated PDF to its destination and record publication status."""
            output_path = Path(job["result"]["output_path"])
            try:
                published_path = pdf_utils.publish_pdf(
                    output_path,
                    Path(destination),
                )
            except OSError as e:
                ti.xcom_push(
                    **pdf_utils.DocumentStatus(
                        document=document,
                        status=pdf_utils.DocumentStatus.ERROR_PUBLISHING,
                        job_id=job.get("id", "UNKNOWN"),
                        date_done=job["date_done"],
                        output_path=output_path,
                        error=str(e),
                    )
                )
                raise AirflowFailException(e)

            logger.info("Published PDF: %s", published_path)
            ti.xcom_push(
                **pdf_utils.DocumentStatus(
                    document=document,
                    status=pdf_utils.DocumentStatus.PUBLISHED,
                    job_id=job.get("id", "UNKNOWN"),
                    date_done=job["date_done"],
                    output_path=published_path,
                )
            )
            return document

        @task(map_index_template=TASKFLOW_DOCUMENT_INDEX, trigger_rule="all_done")
        def return_document_status(
            document: pdf_utils.DocumentWorkItem,
            ti: TaskInstance
        ) -> dict:
            """Return a standardized pdf_utils.DocumentStatus summary for the doc

            Handles skips, exceptions, and success-cases."""

            for task_id in (
                "process_document.publish_pdf",
                "process_document.validate_pdf",
                "process_document.check_job_status",
                "process_document.check_if_processed",
            ):
                status = ti.xcom_pull(
                    task_ids=task_id,
                    key="document_status",
                    map_indexes=ti.map_index,
                )
                if status is not None:
                    return status

            return {
                "document": document,
                "job_id": None,
                "status": pdf_utils.DocumentStatus.ERROR_PROCESSING,
                "output_path": None,
                "date_done": datetime.now(timezone.utc).isoformat(),
                "error": "Processing ended without a recorded status; see task logs.",
            }

        processed_check = check_if_processed(
            document=document,
            destination=destination,
        )
        workspace = prepare_workspace(document=document, run_path=run_path)
        language = determine_language(document=document, language="{{ params.language }}")
        file_list = prepare_images(
            document=document,
            workspace_path=workspace,
            max_resolution="{{ params.max_resolution }}",
        )
        processed_check >> [workspace, language]
        submitted_job = pdf_utils.SubmitOcrJobOperator(
            task_id="submit_ocr_job",
            map_index_template=HTTP_DOCUMENT_INDEX,
            document=document,
            language=language,
            file_list_path=file_list,
            available_languages=available_languages,
            track_job=True,
        )
        completed_job = pdf_utils.OcrJobSensor(
            task_id="await_job_completion",
            map_index_template=HTTP_DOCUMENT_INDEX,
            document=document,
            endpoint=submitted_job.output,
            tracked_file_list=cast(str, file_list),
            max_poll_interval="{{ params.max_poll_interval }}",
            max_total_poll_time="{{ params.max_total_poll_time }}",
        )
        successful_job = check_job_status(document=document, job=completed_job.output)
        validated_job = validate_pdf(document=document, job=successful_job)
        published_doc = publish_pdf(
            document=document,
            job=validated_job,
            destination=destination,
        )
        document_status = return_document_status(document=document)

        [language, file_list, published_doc] >> document_status

        return document_status

    @task
    def write_batch_results(results: list[dict], run_path: str) -> None:
        """Publish the normalized child report before assigning failure."""
        write_text(checked_path(Path(run_path) / RESULTS), json.dumps(pdf_utils.normalize_results(results)))

    @task
    def check_for_errors(results) -> None:
        """Mark success/failure based on job results

        A run is successful iff at least one document was discovered and none failed.
        Skipped documents are considered acceptable.
        """

        results = pdf_utils.normalize_results(results)

        if not results:
            raise AirflowFailException("No documents were discovered.")

        errors = [
            r for r in results if r["status"] not in {
                pdf_utils.DocumentStatus.PDF_ALREADY_EXISTS,
                pdf_utils.DocumentStatus.PUBLISHED
            }
        ]
        if errors:
            raise AirflowFailException(
                json.dumps(
                    {
                        "message": "Some documents failed to publish",
                        "unpublished": errors,
                    }, indent=2,
                )
            )

    source_path, destination_path = input_paths()
    run_path = prepare_run_directory()
    documents = load_manifest(source=source_path, run_path=run_path)
    document_results = process_document.partial(
        run_path=run_path,
        destination=destination_path,
        available_languages=fetch_ocr_languages(documents=documents, destination=destination_path),
    ).expand(document=documents)

    write_batch_results(document_results, run_path) >> check_for_errors(document_results)


@dag(
    dag_id=PARENT_DAG_ID,
    description="Creates searchable PDFs in sequential batches",
    schedule=None,
    catchup=False,
    max_active_runs=1,
    render_template_as_native_obj=True,
    tags=["dlp", "pdf", "creation"],
    params=PARENT_PARAMS,
)
def create_pdfs():
    """Discover documents, dispatch each batch, and report the combined results."""

    @task
    def prepare_run_directory(source: str, destination: str) -> str:
        """Publish the batch plan and return the parent scratch directory."""
        context = get_current_context()
        run_params = context["params"]
        base = storage.validate_path(Path(Variable.get("pdf_creation_scratch_base")), kind="run base")
        parent = parent_directory(base, context["run_id"])
        if not checked_path(parent / "batches").exists():
            storage.validate_path(Path(destination), kind="destination")
            pdf_utils.validate_source_structure(Path(source))
            documents = pdf_utils.discover_documents(Path(source))
            write_batches(
                parent, [document["source"] for document in documents], run_params["batch_size"],
                {key: run_params[key] for key in PROCESSING_PARAMS},
            )
        return str(parent)

    @task(trigger_rule="all_done")
    def generate_summary(run_path: str | None, source: str, destination: str) -> bool:
        """Write the parent report and return whether all documents resolved successfully."""
        if not run_path:
            raise AirflowFailException("No batch plan was created.")
        context = get_current_context()
        results, issues = pdf_report.collect_batch_results(Path(run_path))
        html = pdf_report.render_results_html(
            source=source, destination=destination, language=context["params"]["language"],
            results=results, batch_issues=issues,
        )
        report_dir = static_files_run_dir(context["dag"].dag_id, context["run_id"])
        write_text(report_dir / "index.html", html)
        return bool(results) and not issues and all(
            row["status"] in pdf_report.SUCCESSFUL_RESULTS for row in results
        )

    @task
    def check_for_errors(successful: bool) -> None:
        """Fail the parent after publishing its results if work remains unresolved."""
        if not successful:
            raise AirflowFailException("PDF creation did not complete successfully. See the run report.")

    @task.run_if(
        lambda context: context["params"]["cleanup_after_successful_run"],
        skip_message="Skipping cleanup of scratch directory per user request.",
    )
    @task
    def cleanup_run(run_path: str) -> None:
        """Remove the parent scratch tree after a successful run."""
        run_id = get_current_context()["run_id"]
        base = Variable.get("pdf_creation_scratch_base")
        if validate_cleanup_directory(run_path, base, run_id) and ocr_jobs_finished(Path(run_path)):
            remove_run_directory(run_path)

    source_path, destination_path = input_paths()
    run_path = prepare_run_directory(source_path, destination_path)
    dispatch = DispatchPdfBatches(task_id="dispatch_batches", run_path=run_path, retries=2)
    report = generate_summary(run_path, source_path, destination_path)
    dispatch >> report >> check_for_errors(report) >> cleanup_run(run_path)


process_pdf_batch()
create_pdfs()
