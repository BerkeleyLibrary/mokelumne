"""DAG for creating searchable PDFs from directories of source images."""

import logging
from collections.abc import Iterable
from datetime import datetime, timezone
from pathlib import Path
from typing import TypedDict, cast
from urllib.parse import quote

from airflow.providers.smtp.operators.smtp import EmailOperator
from airflow.sdk import (
    Context,
    LoopDecision,
    Variable,
    conf,
    dag,
    task,
    task_group,
)
from airflow.sdk.exceptions import AirflowFailException, AirflowSkipException
from airflow.sdk.execution_time.loop import LoopContextAccessor
from airflow.sdk.types import TaskInstance

from mokelumne.plugins.static_files.helpers import static_files_run_dir, static_path_to_url
from mokelumne.util import params, pdf_report, pdf_utils, storage
from mokelumne.util.file_transfer import build_volume_path
from mokelumne.util.pdf_creation_cleanup_utils import (
    remove_run_directory,
    validate_cleanup_directory,
)

logger = logging.getLogger(__name__)

DOCUMENT_PROCESSING_TASK_IDS = (
    "check_if_processed",
    "prepare_workspace",
    "determine_language",
    "prepare_images",
    "submit_ocr_job",
    "await_job_completion",
    "check_job_status",
    "validate_pdf",
    "publish_pdf",
)

sf_var = Variable.get("expose_pdf_creation_e2e_fixtures", default=False)
SHOW_FIXTURES = str(sf_var).strip().lower() in {"true", "1", "t", "y", "yes"}
VALID_PDF_VOLUMES = storage.get_assets_volumes(include_fixtures=SHOW_FIXTURES)

MAX_BATCH_ITERATIONS = int(
    Variable.get("pdf_creation_max_batch_iterations", default=10_000)
)
MAX_BATCH_SIZE = int(
    Variable.get("pdf_creation_max_batch_size", default=1_000)
)


class Manifest(TypedDict):
    """Location and size of the immutable discovery result."""

    path: str
    document_count: int


class BatchCursor(TypedDict):
    """Position of the manifest reader at the end of a batch."""

    next_offset: int
    at_end: bool


def record_document_failure(context: Context) -> None:
    """Save concise failure details and the failed task's Airflow log URL.

    :param context: Airflow task callback context.
    :type context: Context
    """
    ti = context["ti"]
    exception = context["exception"]
    exception_text = f"{type(exception).__name__}: {' '.join(str(exception).split())}"
    if len(exception_text) > 500:
        exception_text = f"{exception_text[:497]}..."

    failure_detail: pdf_report.FailureDetail = {
        "task_id": ti.task_id,
        "exception": exception_text,
        "log_url": ti.log_url,
    }
    ti.xcom_push(key="failure_details", value=failure_detail)


def _pull_document_failure_details(
    ti: TaskInstance,
    group_id: str,
) -> list[pdf_report.FailureDetail]:
    """Retrieve saved failure details for every processing task of this document.

    :param ti: The status collector's task instance.
    :type ti: TaskInstance
    :param group_id: The mapped document task-group ID.
    :type group_id: str
    :returns: Captured exception details and task log links.
    :rtype: list[pdf_report.FailureDetail]
    """
    details: list[pdf_report.FailureDetail] = []
    for task_id in DOCUMENT_PROCESSING_TASK_IDS:
        detail = ti.xcom_pull(
            task_ids=f"{group_id}.{task_id}",
            key="failure_details",
            map_indexes=ti.map_index,
        )
        if detail is not None:
            details.append(cast(pdf_report.FailureDetail, detail))
    return details


def manifest_complete(*, loop: LoopContextAccessor) -> LoopDecision:
    """Stop the Task Loop when its completed batch reached the end of the manifest.

    :param Any loop: Airflow context for the current loop iteration.
    :returns: The gate's decision and its explanation.
    :rtype: LoopDecision
    """
    if loop.result["at_end"]:
        return LoopDecision(stop=True, reason="Reached the end of the manifest")
    return LoopDecision(stop=False, reason="More documents remain in the manifest")


def completion_email_content(
    context: Context,
    jinja_env: object,  # pylint: disable=unused-argument
) -> str:
    """Read the prepared email body or render a fallback notification."""
    ti = context["ti"]
    run_params = context["params"]

    if ti.xcom_pull(task_ids="generate_summary") is not None:
        try:
            return (
                static_files_run_dir(ti.dag_id, ti.run_id) / "email.html"
            ).read_text(encoding="utf-8")
        except (OSError, UnicodeError):
            logger.warning("Could not read the prepared email body.", exc_info=True)

    source = ti.xcom_pull(task_ids="build_path")
    destination = ti.xcom_pull(task_ids="build_path__1")

    if source is None:
        source = str(
            Path(run_params["source_volume"]) / run_params["source_subdirectory"]
        )

    if destination is None:
        destination = str(
            Path(run_params["destination_volume"]) / run_params["destination_subdirectory"]
        )

    base_url = conf.get("api", "base_url").rstrip("/")
    dag_id = quote(ti.dag_id, safe="")
    run_id = quote(ti.run_id, safe="")
    report_url = f"{base_url}/dags/{dag_id}/runs/{run_id}"

    return pdf_report.render_results_html(
        source=source,
        destination=destination,
        language=run_params["language"],
        results=None,
        summary_only=True,
        report_url=report_url,
    )


@dag(
    description="Creates searchable PDFs from directories of source images",
    schedule=None,
    catchup=False,
    render_template_as_native_obj=True,
    tags=["dlp", "pdf", "creation"],
    params={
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
            title="Destination volume",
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
        "cleanup_after_successful_run": params.configurable_param(
            "pdf_creation_cleanup_after_successful_run_",
            default=True,
            type="boolean",
            title="Cleanup scratch directory after run?",
            description="If true, the scratch directory will be deleted after a successful run.",
            section="Advanced Configuration",
        ),
        "timeout_scaling_factor": params.configurable_param(
            "pdf_creation_timeout_scaling_factor_",
            default=1.5,
            type="number",
            minimum=1.0,
            title="Timeout scaling factor",
            description=(
                "Multiplier applied to the estimated OCR processing time "
                "before adding the queue-wait budget."
            ),
        ),
        "queue_wait_budget_seconds": params.configurable_param(
            "pdf_creation_queue_wait_budget_seconds_",
            default=pdf_utils.DEFAULT_OCR_QUEUE_WAIT_BUDGET_SECONDS,
            type="integer",
            minimum=0,
            title="Queue wait budget (seconds)",
            description=(
                "Additional time added to the scaled OCR processing estimate "
                "to allow for Quiabo queue wait."
            ),
            section="Advanced Configuration",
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
            section="Advanced Configuration",
        ),
        "batch_size": params.configurable_param(
            "pdf_creation_batch_size_",
            default=25,
            type="integer",
            minimum=1,
            maximum=MAX_BATCH_SIZE,
            title="Documents per batch",
            description="Maximum number of documents to process in each loop iteration.",
            section="Advanced Configuration",
        ),
        "email": params.configurable_param(
            "pdf_creation_email_",
            type="string",
            format="idn-email",
            title="Email address",
            description="Email address to notify when PDF creation completes.",
        ),
    },
)
def pdf_creation(): # pylint: disable=too-many-locals
    """Create searchable PDFs from document directories."""

    @task
    def build_path(volume: str, subdirectory: str) -> str:
        """Build a str-based expanded path."""
        return str(build_volume_path(volume=volume, subdirectory=subdirectory))

    @task
    def validate_inputs(source: str, destination: str) -> None:
        """Validate the source, destination, and scratch directories."""
        source_path = Path(source)
        destination_path = Path(destination)
        scratch_base = Path(Variable.get("pdf_creation_scratch_base"))

        storage.validate_path(path=source_path, kind="source")
        storage.validate_path(path=destination_path, kind="destination")
        storage.validate_path(path=scratch_base, kind="run base")

    @task
    def prepare_run_directory(run_id: str) -> str:
        """Create and return the scratch directory for this Dag run."""
        scratch_base = str(Path(Variable.get("pdf_creation_scratch_base")).resolve())
        run_path = storage.run_dir(run_id, base_dir=scratch_base)
        if not validate_cleanup_directory(str(run_path), scratch_base, run_id):
            raise FileNotFoundError(f"Run scratch directory does not exist: {run_path}")
        return str(run_path)

    @task(multiple_outputs=False)
    def discover_documents(source: str, run_path: str, batch_size: int) -> Manifest:
        """Create or reuse the run's ordered manifest and validate the batch configuration."""
        batch_limit = min(MAX_BATCH_SIZE, conf.getint("core", "max_map_length"))
        if not 1 <= batch_size <= batch_limit:
            raise AirflowFailException(
                f"Documents per batch must be between 1 and {batch_limit:,}."
            )

        source_path = Path(source)
        manifest_path = Path(run_path) / "manifest.txt"
        if not storage.regular_file_exists(manifest_path):
            pdf_utils.validate_source_structure(source_path)
            documents = pdf_utils.discover_documents(source_path)
            storage.write_directory_manifest(
                manifest_path, source_path, (Path(item["source"]).name for item in documents),
            )
        else:
            documents, _, _ = storage.read_directory_manifest(manifest_path, source_path)
        total_documents = len(documents)
        if total_documents > batch_size * MAX_BATCH_ITERATIONS:
            raise AirflowFailException(
                f"The manifest lists {total_documents:,} documents, which exceeds "
                f"{MAX_BATCH_ITERATIONS:,} iterations at {batch_size:,} documents per batch."
            )
        return {"path": str(manifest_path), "document_count": total_documents}

    @task
    def fetch_ocr_languages(manifest: Manifest, source: str, destination: str) -> list[str]:
        """Fetch one language list for the run when any document needs OCR."""
        documents, _, _ = storage.read_directory_manifest(Path(manifest["path"]), Path(source))
        destination_path = Path(destination)
        if all((destination_path / f"{document.name}.pdf").is_file() for document in documents):
            return []
        return pdf_utils.get_ocr_languages()

    @task_group(default_args={"on_failure_callback": record_document_failure})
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
                    ) # pyright: ignore[reportArgumentType]
                )
                raise AirflowSkipException(
                    f"Skipping document because output PDF already exists: {existing_filepath}"
                )

        @task(map_index_template=TASKFLOW_DOCUMENT_INDEX)
        def prepare_workspace(document: pdf_utils.DocumentWorkItem, run_path: str) -> str:
            """Create the document workspace and return its path."""
            workspace_path = pdf_utils.prepare_workspace(
                Path(run_path), Path(document["source"]).name,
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
                    )  # pyright: ignore[reportArgumentType]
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
                    ) # pyright: ignore[reportArgumentType]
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
                    ) # pyright: ignore[reportArgumentType]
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
                ) # pyright: ignore[reportArgumentType]
            )
            return document

        @task(map_index_template=TASKFLOW_DOCUMENT_INDEX, trigger_rule="none_failed")
        def wait_for_document_completion(
            document: pdf_utils.DocumentWorkItem,
        ) -> None:
            """Wait until document tasks succeed, skip, or exhaust their retries."""
            logger.debug("Document processing completed for %s", document["source"])

        @task(map_index_template=TASKFLOW_DOCUMENT_INDEX, trigger_rule="all_done")
        def return_document_status(
            document: pdf_utils.DocumentWorkItem,
            ti: TaskInstance
        ) -> dict | None:
            """Return a recorded status, leaving failures for run-level reconciliation."""

            group_id = ti.task_id.rsplit(".", 1)[0]
            failure_details = _pull_document_failure_details(ti, group_id)
            for task_id in (
                "publish_pdf",
                "validate_pdf",
                "check_job_status",
                "check_if_processed",
            ):
                status = ti.xcom_pull(
                    task_ids=f"{group_id}.{task_id}",
                    key="document_status",
                    map_indexes=ti.map_index,
                )
                if status is not None:
                    language = ti.xcom_pull(
                        task_ids=f"{group_id}.determine_language",
                        key="return_value",
                        map_indexes=ti.map_index,
                    )
                    return status | {
                        "document": document,
                        "language": language,
                        "failure_details": failure_details,
                    }

            if not failure_details:
                return None

            submitted_job = ti.xcom_pull(
                task_ids=f"{group_id}.submit_ocr_job",
                key="return_value",
                map_indexes=ti.map_index,
            )
            language = ti.xcom_pull(
                task_ids=f"{group_id}.determine_language",
                key="return_value",
                map_indexes=ti.map_index,
            )
            return {
                "document": document,
                "job_id": submitted_job.get("job_id") if submitted_job else None,
                "status": pdf_utils.DocumentStatus.ERROR_PROCESSING,
                "output_path": None,
                "date_done": None,
                "error": "One or more processing tasks failed; see failure details.",
                "language": language,
                "failure_details": failure_details,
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
            job=submitted_job.output,
            timeout_scaling_factor="{{ params.timeout_scaling_factor }}",
            queue_wait_budget_seconds="{{ params.queue_wait_budget_seconds }}",
        )
        successful_job = check_job_status(document=document, job=completed_job.output)
        validated_job = validate_pdf(document=document, job=successful_job)
        published_doc = publish_pdf(
            document=document,
            job=validated_job,
            destination=destination,
        )
        processing_complete = wait_for_document_completion(document=document)
        document_status = return_document_status(document=document)

        [language, file_list, published_doc] >> processing_complete
        processing_complete >> document_status

        return document_status

    @task_group(prefix_group_id=False)
    def process_batch(
        manifest: Manifest, source: str, run_path: str, destination: str,
        available_languages: list[str],
    ) -> None:
        """Read and process one batch of documents from the manifest."""

        @task
        def read_batch(
            manifest: Manifest, source: str, batch_size: int, ti: TaskInstance,
            *, loop: LoopContextAccessor,
        ) -> list[pdf_utils.DocumentWorkItem]:
            """Read enough entries to expand the mapped document group for this iteration."""
            offset = 0 if loop.index == 1 else loop.previous["next_offset"]
            paths, next_offset, at_end = storage.read_directory_manifest(
                Path(manifest["path"]), Path(source), offset=offset, limit=batch_size,
            )
            cursor: BatchCursor = {"next_offset": next_offset, "at_end": at_end}
            ti.xcom_push(key="cursor", value=cursor)
            return [{"source": str(path), "output": f"{path.name}.pdf"} for path in paths]

        @task(trigger_rule="all_done", multiple_outputs=False)
        def finish_batch(cursor: BatchCursor) -> BatchCursor:
            """Return the cursor after document processing has reached terminal states."""
            return cursor

        documents = read_batch(
            manifest, source, batch_size="{{ params.batch_size }}",  # type: ignore[arg-type]
        )
        outcomes = process_document.partial(
            run_path=run_path, destination=destination, available_languages=available_languages,
        ).expand(document=documents)
        outcomes >> finish_batch(documents["cursor"])  # type: ignore[index]

    @task(trigger_rule="all_done")
    def generate_summary(  # pylint: disable=too-many-arguments
        results: Iterable[dict | None] | None,
        *,
        submitted_jobs: Iterable[dict | None] | None,
        manifest: Manifest,
        source: str,
        destination: str,
        language: str,
        dag_id: str,
        run_id: str,
    ) -> int:
        """Write the HTML report and completion email; return the failed-document count."""
        documents, _, _ = storage.read_directory_manifest(Path(manifest["path"]), Path(source))
        if len(documents) != manifest["document_count"]:
            raise AirflowFailException("The document manifest changed during the run.")
        submitted_jobs_by_source = {
            job["document"]["source"]: job
            for job in (submitted_jobs or [])
            if job is not None and "document" in job
        }
        report_results_by_source: dict[str, pdf_report.JobResult] = {
            str(document): pdf_report.JobResult(
                document={
                    "source": str(document),
                    "output": f"{document.name}.pdf",
                },
                job_id=submitted_jobs_by_source.get(str(document), {}).get("job_id"),
                status=pdf_utils.DocumentStatus.ERROR_PROCESSING,
                output_path=None,
                date_done=None,
                error=(
                    "Processing failed without a final status; "
                    "see the failed task logs for details."
                ),
                language=None,
            )
            for document in documents
        }
        for result in results or []:
            if result is None or "document" not in result:
                continue
            document_source = result["document"]["source"]
            if document_source in report_results_by_source:
                report_results_by_source[document_source] = pdf_report.JobResult(
                    document=result["document"],
                    job_id=result["job_id"],
                    status=result["status"],
                    output_path=result["output_path"],
                    date_done=result["date_done"],
                    error=result["error"],
                    language=result["language"],
                    failure_details=result.get("failure_details", []),
                )

        report_path = static_files_run_dir(dag_id, run_id) / "index.html"

        def render(summary_only: bool) -> str:
            return pdf_report.render_results_html(
                source=source,
                destination=destination,
                language=language,
                results=report_results_by_source.values(),
                summary_only=summary_only,
                report_url=static_path_to_url(report_path) if summary_only else None,
            )

        report_path.write_text(render(summary_only=False), encoding="utf-8")

        (report_path.parent / "email.html").write_text(
            render(summary_only=True), encoding="utf-8",
        )

        return pdf_report.count_results(report_results_by_source.values())["failed"]

    @task
    def check_for_errors(failed_document_count: int) -> None:
        """Fail the run if summary generation has recorded any document errors."""
        if failed_document_count:
            raise AirflowFailException(
                f"{failed_document_count:,} document(s) failed to publish. "
                "See the PDF creation report."
            )

    @task.run_if(
        lambda context: context["params"]["cleanup_after_successful_run"],
        skip_message="Skipping cleanup of scratch directory per user request.",
    )
    @task
    def cleanup_run(scratch_path: str, run_id: str) -> None:
        """Delete the scratch directory for this Dag run when enabled."""
        if validate_cleanup_directory(scratch_path, Variable.get("pdf_creation_scratch_base"), run_id):
            remove_run_directory(scratch_path)

    source_path = build_path(
        volume="{{ params.source_volume }}",
        subdirectory="{{ params.source_subdirectory }}"
    )

    destination_path = build_path(
        volume="{{ params.destination_volume }}",
        subdirectory="{{ params.destination_subdirectory }}"
    )

    validation = validate_inputs(
        source=source_path,
        destination=destination_path,
    )
    run_path = prepare_run_directory(run_id="{{ run_id }}")
    manifest = discover_documents(source_path, run_path, batch_size="{{ params.batch_size }}")
    validation >> run_path

    batches = process_batch.partial(
        manifest=manifest,
        source=source_path,
        run_path=run_path,
        destination=destination_path,
        available_languages=fetch_ocr_languages(manifest, source_path, destination_path),
    ).loop(max_iterations=MAX_BATCH_ITERATIONS, until=manifest_complete)

    failures = generate_summary(
        results=batches["process_document"]["return_document_status"].output,
        submitted_jobs=batches["process_document"]["submit_ocr_job"].output,
        manifest=manifest,
        source=source_path,
        destination=destination_path,
        language="{{ params.language }}",
        dag_id="{{ dag.dag_id }}",
        run_id="{{ run_id }}",
    )

    error_check = check_for_errors(failures)
    batches >> error_check >> cleanup_run(run_path, run_id="{{ run_id }}")

    send_email = EmailOperator(
        task_id="send_email",
        trigger_rule="all_done",
        to="{{ params.email }}",
        subject=(
            "PDF Creation Results: "
            "{{ params.source_subdirectory or params.source_volume }} "
            "({{ run_id }})"
        ),
        from_email="lib-noreply@berkeley.edu",
        html_content=completion_email_content,
    )


    failures >> send_email
    error_check >> send_email


pdf_creation()
