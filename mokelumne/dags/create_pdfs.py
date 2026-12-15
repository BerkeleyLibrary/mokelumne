"""Run one PDF batch through a parent and child Dag.

The parent ``create_pdfs`` writes ``manifest.txt`` on shared scratch and starts
``_create_pdfs__process_batch``. The child maps one task group per listed document
and writes ``report.json`` for the parent to read.
"""

import json
import logging
import os
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, cast

from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import Param, Variable, dag, task, task_group
from airflow.sdk.exceptions import AirflowFailException, AirflowSkipException
from airflow.sdk.types import TaskInstance

from mokelumne.util import pdf_batch, pdf_utils, storage

logger = logging.getLogger(__name__)

PDF_VOLUMES = storage.get_assets_volumes(
    include_fixtures=os.getenv("AIRFLOW_VAR_EXPOSE_PDF_CREATION_E2E_FIXTURES", "").strip().lower()
    in {"true", "1", "t", "y", "yes"},
)
PROCESSING_PARAMS = {
    "source_volume": Param(PDF_VOLUMES[0], type="string", enum=PDF_VOLUMES, title="Source volume"),
    "source_subdirectory": Param("", type="string", title="Source subdirectory"),
    "destination_volume": Param(
        PDF_VOLUMES[1], type="string", enum=PDF_VOLUMES, title="Destination volume",
    ),
    "destination_subdirectory": Param("", type="string", title="Destination subdirectory"),
    "language": Param(pdf_utils.DEFAULT_OCR_LANGUAGES, type="string", title="OCR language"),
    "timeout_scaling_factor": Param(1.5, type="number", minimum=1.0, title="Timeout scaling factor"),
    "max_resolution": Param(200, type="integer", minimum=150, maximum=600, title="Maximum resolution"),
}
SUCCESSFUL_DOCUMENT_STATES = {
    pdf_utils.DocumentStatus.PUBLISHED,
    pdf_utils.DocumentStatus.PDF_ALREADY_EXISTS,
}
# Native rendering otherwise interprets a numeric run ID as an integer.
RUN_ID_TEMPLATE = "{{ run_id | pprint }}"
RUN_PARAMS_TEMPLATE = cast(dict[str, Any], "{{ params }}")


def _push_document_status(ti: TaskInstance, status: pdf_utils.DocumentStatus) -> None:
    """Write the document status to the task instance's XCom."""
    ti.xcom_push(key=cast(str, status["key"]), value=status["value"])


@dag(
    dag_id=pdf_batch.PARENT_DAG_ID,
    description=f"Create searchable PDFs from a single batch of up to {pdf_batch.MAX_DOCUMENTS} documents",
    schedule=None,
    catchup=False,
    is_paused_upon_creation=True,
    render_template_as_native_obj=True,
    tags=["dlp", "pdf", "creation"],
    params=PROCESSING_PARAMS,
)
def create_pdfs() -> None:
    """Prepare a manifest, trigger its child, and read the child's report."""

    @task(multiple_outputs=True)
    def prepare_batch(parent_run_id: str, run_params: dict[str, Any]) -> dict[str, Any]:
        """Return the child run ID and processing configuration.

        :param str parent_run_id: ID of the parent Dag run.
        :param run_params: Rendered Dag run parameters.
        :type run_params: dict[str, Any]
        :returns: The trigger arguments for the planned batch.
        :rtype: dict[str, Any]
        """
        processing = {key: run_params[key] for key in PROCESSING_PARAMS}
        source = pdf_batch.volume_directory(
            processing["source_volume"], processing["source_subdirectory"],
        )
        pdf_batch.volume_directory(
            processing["destination_volume"], processing["destination_subdirectory"],
        )
        batch = pdf_batch.batch_directory(Variable.get("pdf_creation_scratch_base"), parent_run_id)
        manifest = pdf_batch.checked_scratch_path(batch / pdf_batch.MANIFEST_NAME)
        if not manifest.is_file():
            pdf_utils.validate_source_structure(source)
            documents = pdf_utils.discover_documents(source)
            batch.parent.mkdir(parents=True, exist_ok=True)
            manifest = pdf_batch.write_manifest(batch, documents)
        child_conf = processing | {"parent_run_id": parent_run_id, "manifest_file": str(manifest)}
        return {"child_run_id": batch.name, "child_conf": child_conf}

    @task(do_xcom_push=False)
    def read_batch_report(parent_run_id: str) -> None:
        """Read the child's report from scratch and surface the batch outcome.

        :param str parent_run_id: ID of the parent Dag run.
        """
        batch = pdf_batch.batch_directory(
            Variable.get("pdf_creation_scratch_base"), parent_run_id,
        )
        report = pdf_batch.checked_scratch_path(batch / pdf_batch.REPORT_NAME)
        results = json.loads(report.read_text(encoding="utf-8"))
        if not isinstance(results, list) or not results:
            raise AirflowFailException("The PDF batch report is empty or invalid.")
        counts = Counter(result["status"] for result in results)
        logger.info("PDF batch %s results from %s: %s", batch.name, report, dict(counts))
        if counts.keys() - SUCCESSFUL_DOCUMENT_STATES:
            raise AirflowFailException("Some documents failed to publish. See the PDF batch report.")

    prepared = prepare_batch(parent_run_id=RUN_ID_TEMPLATE, run_params=RUN_PARAMS_TEMPLATE)
    dispatch = TriggerDagRunOperator(
        task_id="dispatch_batch",
        trigger_dag_id=pdf_batch.CHILD_DAG_ID,
        trigger_run_id=cast(str, prepared["child_run_id"]),
        conf=cast(dict[str, Any], prepared["child_conf"]),
        logical_date=None,
        wait_for_completion=True,
        # Let the parent read the batch report even when the child fails.
        allowed_states=["success", "failed"],
        failed_states=[],
        fail_when_dag_is_paused=True,
        deferrable=True,
        poke_interval=5,
        retries=0,
    )
    dispatch >> read_batch_report(parent_run_id=RUN_ID_TEMPLATE)


@dag(
    dag_id=pdf_batch.CHILD_DAG_ID,
    description="Process PDFs listed in a single batch manifest",
    schedule=None,
    catchup=False,
    is_paused_upon_creation=True,
    access_control={},
    render_template_as_native_obj=True,
    tags=["dlp", "pdf", "creation"],
    params=PROCESSING_PARAMS | {
        "parent_run_id": Param("", type="string"),
        "manifest_file": Param("", type="string"),
    },
)
def process_pdf_batch() -> None:
    """Map the existing PDF document workflow over the manifest."""

    @task(multiple_outputs=True)
    def batch_paths(child_run_id: str, run_params: dict[str, Any]) -> dict[str, str]:
        """Validate the child run and resolve its input and output directories.

        :param str child_run_id: ID of the child Dag run.
        :param run_params: Rendered Dag run parameters.
        :type run_params: dict[str, Any]
        :returns: Validated source, destination, batch, and workspace paths.
        :rtype: dict[str, str]
        """
        batch = pdf_batch.batch_directory(
            Variable.get("pdf_creation_scratch_base"), run_params["parent_run_id"],
        )
        if child_run_id != batch.name:
            raise AirflowFailException("This child run ID does not match its PDF batch.")
        source = pdf_batch.volume_directory(
            run_params["source_volume"], run_params["source_subdirectory"],
        )
        destination = pdf_batch.volume_directory(
            run_params["destination_volume"], run_params["destination_subdirectory"],
        )
        workspace = pdf_batch.checked_scratch_path(batch / "work")
        return {
            "source": str(source),
            "destination": str(destination),
            "batch": str(batch),
            "work": str(workspace),
        }

    @task
    def load_manifest(batch: str, source: str, manifest_file: str) -> list[pdf_utils.DocumentWorkItem]:
        """Return the validated documents in manifest order for task mapping.

        :param str batch: Expected batch directory.
        :param str source: Validated image source directory.
        :param str manifest_file: Manifest supplied by the parent.
        :returns: The document work items.
        :rtype: list[pdf_utils.DocumentWorkItem]
        """
        return pdf_batch.read_manifest(Path(batch), manifest_file, Path(source))

    @task
    def fetch_ocr_languages(documents: list[pdf_utils.DocumentWorkItem], destination: str) -> list[str]:
        """Fetch Quiabo's language list when at least one document needs OCR.

        :param list[pdf_utils.DocumentWorkItem] documents: Work items in the batch.
        :param str destination: Directory for finished PDFs.
        :returns: Available OCR languages.
        :rtype: list[str]
        """
        if all((Path(destination) / document["output"]).is_file() for document in documents):
            raise AirflowSkipException("No documents need OCR.")
        return pdf_utils.get_ocr_languages()

    # The document task group mirrors pdf_creation while the legacy DAG remains in service.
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
            ti: TaskInstance | None = None,
        ) -> None:
            """Skip documents whose destination PDF already exists."""
            assert ti is not None
            destination_path = Path(destination)
            if pdf_utils.output_exists(destination_path, document["output"]):
                existing_filepath = destination_path / document["output"]
                _push_document_status(
                    ti,
                    pdf_utils.DocumentStatus(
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
            ti: TaskInstance | None = None,
        ) -> dict:
            """Fail unsuccessful OCR jobs and return successful jobs with a completion time."""

            assert ti is not None
            if "SUCCESS" != (status := job.get("status", "UNKNOWN")):
                job_id = job.get("id", "UNKNOWN")
                result = job.get('result', 'UNKNOWN')
                errmsg = f"Job '{job_id}' {status}: {result}"
                _push_document_status(
                    ti,
                    pdf_utils.DocumentStatus(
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
            ti: TaskInstance | None = None,
        ) -> dict:
            """Validate the generated PDF before allowing publication."""
            assert ti is not None
            output_path = Path(job["result"]["output_path"])
            valid, errmsg = pdf_utils.validate_pdf(output_path, job["result"]["sha256"])
            if not valid:
                _push_document_status(
                    ti,
                    pdf_utils.DocumentStatus(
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
            ti: TaskInstance | None = None,
        ) -> dict:
            """Move a validated PDF to its destination and record publication status."""
            assert ti is not None
            output_path = Path(job["result"]["output_path"])
            try:
                published_path = pdf_utils.publish_pdf(
                    output_path,
                    Path(destination),
                )
            except OSError as e:
                _push_document_status(
                    ti,
                    pdf_utils.DocumentStatus(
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
            _push_document_status(
                ti,
                pdf_utils.DocumentStatus(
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
            ti: TaskInstance | None = None,
        ) -> dict:
            """Return the outcome for this mapped document."""

            assert ti is not None
            # Look for a status from the furthest stage first, using this document's map index.
            # Fall back to a generic failure if no stage recorded an outcome.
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
                    return cast(dict[str, Any], status)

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
            job=submitted_job.output,
            timeout_scaling_factor="{{ params.timeout_scaling_factor }}",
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

    @task(do_xcom_push=False)
    def write_batch_report(
        batch: str, documents: list[pdf_utils.DocumentWorkItem], results: Any,
    ) -> None:
        """Write all document results before propagating any processing failure.

        :param str batch: Validated batch directory on shared scratch.
        :param list[pdf_utils.DocumentWorkItem] documents: Work items in manifest order.
        :param Any results: Results from the mapped document status task.
        """
        normalized = pdf_utils.normalize_results(results)
        by_source = {result["document"]["source"]: result for result in normalized}
        if len(normalized) != len(documents) or by_source.keys() != {doc["source"] for doc in documents}:
            raise AirflowFailException("Document results do not match the PDF batch manifest.")
        report = [by_source[doc["source"]] for doc in documents]
        pdf_batch.write_report(Path(batch), report)
        if any(result["status"] not in SUCCESSFUL_DOCUMENT_STATES for result in report):
            raise AirflowFailException("Some documents failed to publish. See the PDF batch report.")

    paths = batch_paths(child_run_id=RUN_ID_TEMPLATE, run_params=RUN_PARAMS_TEMPLATE)
    documents = load_manifest(
        batch=paths["batch"],
        source=paths["source"],
        manifest_file="{{ params.manifest_file }}",
    )
    available_languages = fetch_ocr_languages(documents, paths["destination"])
    results = process_document.partial(
        run_path=paths["work"],
        destination=paths["destination"],
        available_languages=available_languages,
    ).expand(document=documents)
    write_batch_report(batch=paths["batch"], documents=documents, results=results)


create_pdfs()
process_pdf_batch()
