"""Create searchable PDFs in sequential batches within one Airflow Dag run."""

import os
from datetime import timedelta
from pathlib import Path
from typing import Any, cast

from airflow.sdk import (
    BaseOperator, LoopDecision, Param, Variable, XComArg, configuration, dag, get_current_context,
    task, task_group,
)
from airflow.sdk.exceptions import AirflowFailException

from mokelumne.plugins.static_files.helpers import static_file_path
from mokelumne.util import pdf_batch, pdf_report, pdf_utils, storage
from mokelumne.util.pdf_tasks import process_document, task_id

PDF_VOLUMES = storage.get_assets_volumes(
    include_fixtures=os.getenv("AIRFLOW_VAR_EXPOSE_PDF_CREATION_E2E_FIXTURES", "").strip().lower()
    in {"true", "1", "t", "yes"},
)
TASK_TIMEOUT = timedelta(minutes=15)
REPORT_TIMEOUT = timedelta(minutes=30)


def finish_batches(*, loop: Any) -> LoopDecision:
    """Stop after the final batch report is committed."""
    result = loop.result
    return LoopDecision(stop=result["finished"], reason=f"Batch {result['batch']} report written.")


@dag(
    description="Create searchable PDFs from document directories in sequential batches",
    schedule=None,
    catchup=False,
    is_paused_upon_creation=True,
    max_active_runs=1,
    default_args={"execution_timeout": TASK_TIMEOUT},
    render_template_as_native_obj=True,
    tags=["dlp", "pdf", "creation"],
    params={
        "source_volume": Param(
            PDF_VOLUMES[0], type="string", enum=PDF_VOLUMES, title="Source volume",
        ),
        "source_subdirectory": Param("", type="string", title="Source subdirectory"),
        "destination_volume": Param(
            PDF_VOLUMES[1], type="string", enum=PDF_VOLUMES, title="Destination volume",
        ),
        "destination_subdirectory": Param("", type="string", title="Destination subdirectory"),
        "language": Param(pdf_utils.DEFAULT_OCR_LANGUAGES, type="string", title="OCR languages"),
        "max_resolution": Param(
            200, type="integer", minimum=150, maximum=600, title="Maximum resolution (DPI)",
        ),
        "timeout_scaling_factor": Param(
            1.5, type="number", minimum=1, title="OCR timeout scaling factor",
        ),
        "max_total_poll_time": Param(
            pdf_batch.MAX_POLL_SECONDS, type="integer", minimum=1,
            maximum=pdf_batch.MAX_POLL_SECONDS,
            title="Maximum OCR wait per document (seconds)",
        ),
        "batch_size": Param(
            pdf_batch.MAX_BATCH_SIZE, type="integer", minimum=1,
            maximum=pdf_batch.MAX_BATCH_SIZE,
            title="Maximum documents per batch",
        ),
        "cleanup_after_successful_run": Param(
            True, type="boolean", title="Allow scratch cleanup after a successful run?",
        ),
    },
)
def create_pdfs() -> None:
    """Process the saved inventory and publish one report for the run."""

    @task(execution_timeout=REPORT_TIMEOUT, multiple_outputs=True)
    def preflight() -> dict:
        """Validate runtime settings and save the ordered discovery snapshot."""
        context = get_current_context()
        params = context["params"]
        ceiling = min(pdf_batch.MAX_BATCH_SIZE, configuration.conf.getint("core", "max_map_length"))
        if not 1 <= params["batch_size"] <= ceiling:
            raise AirflowFailException(f"Batch size must be between 1 and {ceiling}.")
        directory = pdf_batch.scratch_directory(
            Variable.get("pdf_creation_scratch_base"), context["ti"].run_id,
        )
        if (directory / "snapshot.json").exists():
            snapshot = pdf_batch.load_snapshot(directory)
        else:
            settings: pdf_batch.Settings = {
                "source": str(pdf_batch.volume_directory(
                    params["source_volume"], params["source_subdirectory"],
                )),
                "destination": str(pdf_batch.volume_directory(
                    params["destination_volume"], params["destination_subdirectory"],
                )),
                "batch_size": params["batch_size"],
                "language": params["language"],
                "max_resolution": params["max_resolution"],
                "timeout_scaling_factor": params["timeout_scaling_factor"],
                "max_total_poll_time": params["max_total_poll_time"],
                "cleanup_after_successful_run": params["cleanup_after_successful_run"],
            }
            snapshot = pdf_batch.save_snapshot(directory, settings)
        if snapshot["settings"]["batch_size"] > ceiling:
            raise AirflowFailException(
                f"The saved batch size exceeds the current mapping ceiling of {ceiling}."
            )
        return {"directory": str(directory), "batch_count": pdf_batch.batch_count(snapshot)}

    @task_group
    def process_batch(directory: str, total_batches: int) -> None:
        """Map the existing document workflow over just the current manifest."""

        @task(multiple_outputs=True)
        def start_batch(directory: str, total_batches: int) -> dict:
            """Resolve saved settings and identify the current batch."""
            loop = get_current_context()["ti"].loop
            assert loop is not None
            batch = loop.index
            if batch > total_batches:
                raise AirflowFailException("The iteration has no batch in the discovery snapshot.")
            root = Path(directory)
            snapshot = pdf_batch.load_snapshot(root)
            return dict(snapshot["settings"]) | {
                "batch": batch, "work": str(pdf_batch.batch_directory(root, batch) / "work"),
            }

        @task(show_return_value_in_logs=False)
        def load_manifest(directory: str, batch: int) -> list[pdf_utils.DocumentWorkItem]:
            """Publish or verify the manifest and return its bounded mapping input."""
            root = Path(directory)
            return pdf_batch.prepare_manifest(root, batch, pdf_batch.load_snapshot(root))

        @task
        def fetch_languages(
            documents: list[pdf_utils.DocumentWorkItem], destination: str,
        ) -> list[str]:
            """Look up OCR languages when this batch has an unpublished document."""
            if all((Path(destination) / document["output"]).is_file() for document in documents):
                return []
            return pdf_utils.get_ocr_languages()

        @task(trigger_rule="all_done", multiple_outputs=False)
        def write_report(
            directory: str, manifest_id: str, results_id: str,
        ) -> pdf_batch.BatchReport:
            """Commit a report even when some mapped documents have failed."""
            ti = get_current_context()["ti"]
            assert ti.loop is not None
            if not ti.xcom_pull(task_ids=manifest_id, map_indexes=-1):
                raise AirflowFailException("The batch manifest could not be loaded.")
            root = Path(directory)
            results = pdf_utils.normalize_results(ti.xcom_pull(task_ids=results_id))
            return pdf_batch.write_batch_report(
                root, ti.loop.index, f"{ti.loop.region_id}-{ti.try_number}",
                pdf_batch.load_snapshot(root),
                (cast(pdf_report.JobResult, result) for result in results if result),
            )

        settings = cast(dict, start_batch(directory, total_batches))
        documents = load_manifest(directory, settings["batch"])
        work_items = cast(list[pdf_utils.DocumentWorkItem], documents)
        languages = fetch_languages(work_items, settings["destination"])
        results = process_document.partial(
            run_path=settings["work"],
            destination=settings["destination"],
            available_languages=languages,
            batch=settings,
        ).expand(document=documents)
        report = write_report(directory, task_id(documents), task_id(cast(XComArg, results)))
        results >> report

    @task
    def confirm_loop_completed() -> bool:
        """Record that the loop reached its successful stopping condition."""
        return True

    @task(trigger_rule="all_done", execution_timeout=REPORT_TIMEOUT, do_xcom_push=False)
    def publish_run_report(start_id: str, report_id: str, completion_id: str) -> None:
        """Publish the run summary and fail the run if any work is unresolved."""
        ti = get_current_context()["ti"]
        directory = pdf_batch.scratch_directory(
            Variable.get("pdf_creation_scratch_base"), ti.run_id,
        )
        if not (directory / "snapshot.json").exists():
            raise AirflowFailException("The PDF discovery snapshot was not created.")
        snapshot = pdf_batch.load_snapshot(directory)
        settings = snapshot["settings"]
        results = list(pdf_batch.collect_results(
            directory, snapshot,
            ti.xcom_pull(task_ids=start_id, key="batch"),
            ti.xcom_pull(task_ids=report_id),
        ))
        output_dir = static_file_path(Path(pdf_batch.DAG_ID) / pdf_batch.path_component(ti.run_id))
        html = pdf_report.render_results_html(
            settings["source"], settings["destination"], settings["language"], results,
        )
        pdf_batch.write_atomic(output_dir / "index.html", html, replace=True)
        if not ti.xcom_pull(task_ids=completion_id, map_indexes=-1) or any(
            result["status"] not in pdf_batch.SUCCESSFUL for result in results
        ):
            raise AirflowFailException("Some PDFs failed or remain unresolved. See the run report.")

    plan = cast(dict, preflight())
    batches = process_batch.partial(
        directory=plan["directory"], total_batches=plan["batch_count"],
    ).loop(
        max_iterations=pdf_batch.MAX_DOCUMENTS, until=finish_batches,
    )
    completion = confirm_loop_completed()
    start = cast(BaseOperator, batches["start_batch"])
    report = cast(BaseOperator, batches["write_report"])
    summary = publish_run_report(
        start.task_id, report.task_id, task_id(completion),
    )
    batches >> completion >> summary
    batches >> summary


create_pdfs()
