"""Create searchable PDFs using sequential child Dag runs on shared scratch storage."""

import json
import logging
import os
from collections.abc import Collection
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from airflow.sdk import Param, Variable, dag, get_current_context, task, task_group
from airflow.sdk.configuration import conf
from airflow.sdk.exceptions import AirflowFailException, AirflowSkipException
from airflow.sdk.types import TaskInstance

from mokelumne.plugins.static_files.helpers import static_files_run_dir
from mokelumne.util import pdf_batches as batches, pdf_report, pdf_utils, storage
from mokelumne.util.pdf_creation_cleanup_utils import (
    remove_run_directory, validate_cleanup_directory,
)
from mokelumne.util.pdf_dispatch import CHILD_TIMEOUT, DispatchPdfBatchesOperator

logger = logging.getLogger(__name__)
CHILD_ACCESS: dict[str, dict[str, Collection[str]]] = {
    "PDF Batch Dispatcher": {"DAGs": {"can_read", "can_edit"},
                            "DAG Runs": {"can_create", "can_read"}},
}
SHOW_FIXTURES = os.getenv("AIRFLOW_VAR_EXPOSE_PDF_CREATION_E2E_FIXTURES", "").lower() in {
    "true", "1", "t", "y", "yes",
}
VALID_PDF_VOLUMES = storage.get_assets_volumes(include_fixtures=SHOW_FIXTURES)


def batch_size_limit() -> int:
    """Respect smaller Airflow limits and cap batches at the stock mapping limit."""
    return min(1024, int(conf.getint("core", "max_map_length")))


MAP_LIMIT = batch_size_limit()


def environment_param(prefix: str, **kwargs: Any) -> Param:
    """Apply deployment overrides without accessing the metastore while parsing Dags."""
    for field in ("title", "description", "default"):
        value = os.getenv(f"AIRFLOW_VAR_{prefix}{field}".upper())
        if value is not None:
            kwargs[field] = json.loads(value) if field == "default" else value
    return Param(**kwargs)


PROCESSING = {
    "source_volume": environment_param(
        "pdf_creation_source_volume_",
        default=VALID_PDF_VOLUMES[0],
        type="string",
        title="Source volume",
        description="Root source volume containing the document subdirectories to process.",
        enum=VALID_PDF_VOLUMES,
    ),
    "source_subdirectory": environment_param(
        "pdf_creation_source_subdirectory_",
        default="",
        type="string",
        title="Source subdirectory",
        description=("Relative path within the source volume containing the document "
                     "subdirectories. Do not include leading or final '/'."),
    ),
    "destination_volume": environment_param(
        "pdf_creation_destination_volume_",
        default=VALID_PDF_VOLUMES[1],
        type="string",
        title="Destination volume",
        description="Destination volume where the generated PDFs will be saved.",
        enum=VALID_PDF_VOLUMES,
    ),
    "destination_subdirectory": environment_param(
        "pdf_creation_destination_subdirectory_",
        default="",
        type="string",
        title="Destination subdirectory",
        description=("Relative path within the destination volume where the generated PDFs "
                     "will be saved. Do not include leading or final '/'."),
    ),
    "language": environment_param(
        "pdf_creation_language_",
        default=pdf_utils.DEFAULT_OCR_LANGUAGES,
        type="string",
        minLength=0,
        title="OCR Language",
        description_md=(
            "Tesseract [language codes](https://tesseract-ocr.github.io/tessdoc/"
            "Data-Files-in-different-versions.html) "
            "to use instead of automatic language selection from an "
            "associated Alma record. Language codes should be delimited "
            "by a **+**."
        ),
    ),
    "max_poll_interval": environment_param(
        "pdf_creation_max_poll_interval_",
        default=1,
        type="integer",
        minimum=1,
        maximum=3,
        title="Maximum poll interval",
        description="This is the maximum time in hours between polling attempts.",
    ),
    "max_total_poll_time": environment_param(
        "pdf_creation_max_total_poll_time_",
        default=2,
        type="integer",
        minimum=1,
        maximum=2,
        title="Maximum total poll time",
        description="Maximum time in days from Quiabo submission, including time queued.",
    ),
    "max_resolution": environment_param(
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


@task
def build_path(volume: str, subdirectory: str) -> str:
    """Validate a configured source or destination directory."""
    return str(batches.volume_directory(volume, subdirectory))


def input_paths():
    """Wire validated source and destination paths for either Dag."""
    return (
        build_path(volume="{{ params.source_volume }}",
                   subdirectory="{{ params.source_subdirectory }}"),
        build_path(volume="{{ params.destination_volume }}",
                   subdirectory="{{ params.destination_subdirectory }}"),
    )


@dag(
    dag_id=batches.PARENT_DAG, schedule=None, catchup=False, max_active_runs=1,
    render_template_as_native_obj=True, tags=["dlp", "pdf", "creation"],
    description="Creates searchable PDFs from directories of source images",
    params=PROCESSING | {
        "batch_size": Param(default=min(100, MAP_LIMIT), type="integer", minimum=1,
                            maximum=MAP_LIMIT, title="Documents per batch"),
        "cleanup_after_successful_run": environment_param(
            "pdf_creation_cleanup_after_successful_run_",
            default=True,
            type="boolean",
            title="Cleanup scratch directory after run?",
            description="If true, the scratch directory will be deleted after a successful run.",
        ),
    },
)
def create_pdfs():
    """Discover documents once and report the combined outcome of the child runs."""

    @task
    def prepare_run_directory(run_id: str) -> str:
        """Create validated parent scratch on the shared volume."""
        base = str(storage.validate_path(Variable.get("pdf_creation_scratch_base"), "scratch"))
        parent = batches.parent_directory(base, run_id)
        if parent.exists() and any(parent.iterdir()) and not (parent / "batches/count").is_file():
            raise ValueError(f"Scratch directory already in use: {parent}")
        return str(storage.run_dir(parent.name, base_dir=str(parent.parent)))

    @task
    def prepare_batches(run_path: str, source: str, batch_size: int) -> int:
        """Store ordered manifests and pass only the batch count through XCom."""
        return batches.write_manifests(Path(run_path), Path(source), batch_size,
                                       batch_size_limit())

    @task(trigger_rule="all_done")
    def generate_summary(run_path: str, batch_count: int, source: str, destination: str,
                         run_id: str) -> bool:
        """Publish a parent report even if dispatch failed or its wait expired."""
        issues: list[str] = []
        results: list[pdf_report.JobResult] = []
        if run_path and batch_count:
            results, issues = batches.collect_results(Path(run_path), batch_count, Path(source))
        else:
            issues.append("Discovery did not finish. No batches were dispatched.")
        language = get_current_context()["params"]["language"]
        html = pdf_report.render_results_html(source, destination, language, results, issues)
        if run_id in ("", ".", "..") or Path(run_id).name != run_id:
            raise ValueError(f"Unsafe report run ID: {run_id}")
        output = static_files_run_dir(batches.PARENT_DAG, run_id)
        storage.atomic_write_text(output / "index.html", html)
        return bool(results) and not issues and all(
            row["status"] in batches.ACCEPTED for row in results
        )

    @task
    def check_for_errors(success: bool) -> None:
        """Fail after report publication when processing failed or remains unresolved."""
        if not success:
            raise AirflowFailException("PDF creation incomplete. See the run's Files report.")

    @task.run_if(
        lambda context: context["params"]["cleanup_after_successful_run"],
        skip_message="Skipping cleanup of scratch directory per user request.",
    )
    @task
    def cleanup_run(scratch_path: str, run_id: str) -> None:
        """Delete the scratch directory for this Dag run when enabled."""
        base = Variable.get("pdf_creation_scratch_base")
        if not validate_cleanup_directory(scratch_path, base, run_id):
            return
        if not batches.scratch_idle(Path(scratch_path), get_current_context()["ti"].get_dr_count):
            raise AirflowFailException("Scratch retained because child or OCR work is unresolved")
        remove_run_directory(scratch_path)

    source, destination = input_paths()
    run_path = prepare_run_directory(run_id="{{ run_id }}")
    count = prepare_batches(run_path, source, "{{ params.batch_size }}")
    destination >> count
    dispatch = DispatchPdfBatchesOperator(task_id="dispatch_batches", run_path=run_path,
                                          batch_count=count, retries=2,
                                          retry_delay=timedelta(seconds=30))
    report = generate_summary(run_path, count, source, destination, run_id="{{ run_id }}")
    dispatch >> report
    check_for_errors(report) >> cleanup_run(run_path, run_id="{{ run_id }}")


@dag(
    dag_id=batches.CHILD_DAG, schedule=None, catchup=False, max_active_runs=1,
    dagrun_timeout=CHILD_TIMEOUT, is_paused_upon_creation=False,
    render_template_as_native_obj=True, tags=["dlp", "pdf", "creation"],
    access_control=CHILD_ACCESS,
    params=PROCESSING | {
        "manifest_file": Param(type="string"), "parent_run_id": Param(type="string"),
        "batch_number": Param(type="integer", minimum=1),
    },
)
def process_pdf_batch():
    """Process the authorized manifest in this child's scratch directory."""

    @task
    def batch_workspace(run_id: str) -> str:
        """Bind this run and its processing parameters to the parent's persisted request."""
        params = get_current_context()["params"]
        parent = batches.parent_directory(Variable.get("pdf_creation_scratch_base"),
                                          params["parent_run_id"])
        directory = batches.batch_directory(parent, params["batch_number"])
        if run_id != directory.name:
            raise ValueError("Child run ID does not match parent and batch number")
        record = directory / "dispatch.json"
        if record.is_symlink():
            raise ValueError(f"Unsafe dispatch record: {record}")
        attempt = json.loads(record.read_text(encoding="utf-8"))
        if any(params[key] != value for key, value in attempt["conf"].items()):
            raise ValueError("Child parameters do not match the dispatched batch")
        return str(directory)

    @task
    def read_manifest(run_path: str, manifest_file: str,
                      source: str) -> list[pdf_utils.DocumentWorkItem]:
        """Validate manifest membership before creating any mapped task instances."""
        return batches.read_documents(Path(run_path), manifest_file, Path(source),
                                      batch_size_limit())

    @task
    def fetch_ocr_languages(
        documents: list[pdf_utils.DocumentWorkItem], destination: str,
    ) -> list[str]:
        """Fetch one language list for the run when any document needs OCR."""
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
                Path(run_path) / "work", Path(document["source"]).name,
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
        )
        completed_job = pdf_utils.OcrJobSensor(
            task_id="await_job_completion",
            map_index_template=HTTP_DOCUMENT_INDEX,
            document=document,
            endpoint=submitted_job.output,
            file_list_path=file_list,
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

    @task(trigger_rule="all_done")
    def write_batch_report(run_path: str, results: list[dict],
                           documents: list[pdf_utils.DocumentWorkItem]) -> None:
        """Persist available document outcomes before setting the terminal child state."""
        rows = pdf_utils.normalize_results(results)
        storage.atomic_write_text(Path(run_path) / "report.json", json.dumps(rows))
        if (not documents or len(rows) != len(documents)
                or any(row["status"] not in batches.ACCEPTED for row in rows)):
            raise AirflowFailException("Batch contains unsuccessful or missing document results")

    source, destination = input_paths()
    run_path = batch_workspace(run_id="{{ run_id }}")
    documents = read_manifest(run_path, "{{ params.manifest_file }}", source)
    results = process_document.partial(
        run_path=run_path, destination=destination,
        available_languages=fetch_ocr_languages(documents, destination),
    ).expand(document=documents)
    write_batch_report(run_path, results, documents)


create_pdfs()
process_pdf_batch()
