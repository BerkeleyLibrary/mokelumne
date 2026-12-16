"""DAG for creating searchable PDFs from directories of source images."""

import json
import logging
from pathlib import Path
from typing import cast

from airflow.sdk import Variable, dag, task
from airflow.sdk.exceptions import AirflowFailException, AirflowSkipException

from mokelumne.plugins.static_files.helpers import static_files_run_dir
from mokelumne.util import params, pdf_report, pdf_utils, storage
from mokelumne.util.file_transfer import build_volume_path
from mokelumne.util.pdf_creation_cleanup_utils import remove_run_directory, validate_cleanup_directory
from mokelumne.util.pdf_tasks import process_document

logger = logging.getLogger(__name__)

sf_var = Variable.get("expose_pdf_creation_e2e_fixtures", default=False)
SHOW_FIXTURES = str(sf_var).strip().lower() in {"true", "1", "t", "y", "yes"}
VALID_PDF_VOLUMES = storage.get_assets_volumes(include_fixtures=SHOW_FIXTURES)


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
        "cleanup_after_successful_run": params.configurable_param(
            "pdf_creation_cleanup_after_successful_run_",
            default=True,
            type="boolean",
            title="Cleanup scratch directory after run?",
            description="If true, the scratch directory will be deleted after a successful run.",
        ),
        "timeout_scaling_factor": params.configurable_param(
            "pdf_creation_timeout_scaling_factor_",
            default=1.5,
            type="number",
            minimum=1.0,
            title="Timeout scaling factor",
            description=(
                "Multiplier applied to the estimated OCR processing time "
                "to determine how long to wait for a job to complete."
            ),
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
        """Validate source, destination, and source directory structure."""
        source_path = Path(source)
        destination_path = Path(destination)
        scratch_base = Path(Variable.get("pdf_creation_scratch_base"))

        storage.validate_path(path=source_path, kind="source")
        storage.validate_path(path=destination_path, kind="destination")
        pdf_utils.validate_source_structure(source_path)
        storage.validate_path(path=scratch_base, kind="run base")

    @task
    def prepare_run_directory(run_id: str) -> str:
        """Create and return the scratch directory for this Dag run."""
        scratch_base = Variable.get("pdf_creation_scratch_base")

        run_path = storage.run_dir(run_id, base_dir=scratch_base)

        return str(run_path)

    @task
    def discover_documents(source: str) -> list[pdf_utils.DocumentWorkItem]:
        """Discover document directories and build work items."""
        source_path = Path(source)

        return pdf_utils.discover_documents(source_path)

    @task
    def fetch_ocr_languages(
        documents: list[pdf_utils.DocumentWorkItem], destination: str,
    ) -> list[str]:
        """Fetch one language list for the run when any document needs OCR."""
        destination_path = Path(destination)
        if all((destination_path / document["output"]).is_file() for document in documents):
            raise AirflowSkipException("No documents need OCR.")
        return pdf_utils.get_ocr_languages()

    @task
    def generate_summary(
        results: list[dict],
        source: str,
        destination: str,
        language: str,
        dag_id: str,
        run_id: str,
    ) -> str:
        """Write index.html summarizing published and failed jobs; return its directory."""

        results = pdf_utils.normalize_results(results)

        html = pdf_report.render_results_html(
            source=source,
            destination=destination,
            language=language,
            results=cast(list[pdf_report.JobResult], results),
        )

        output_dir = static_files_run_dir(dag_id, run_id)
        (output_dir / "index.html").write_text(html, encoding="utf-8")
        return str(output_dir)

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
    run_path = prepare_run_directory()
    documents = discover_documents(source=source_path)
    validation >> run_path >> documents

    document_results = process_document.partial(
        run_path=run_path,
        destination=destination_path,
        available_languages=fetch_ocr_languages(documents, destination_path),
    ).expand(document=documents)

    (
        generate_summary(
            results=document_results,
            source=source_path,
            destination=destination_path,
            language="{{ params.language }}",
            dag_id="{{ dag.dag_id }}",
        )
        >> check_for_errors(document_results)
        >> cleanup_run(run_path, run_id="{{ run_id }}")
    )



pdf_creation()
