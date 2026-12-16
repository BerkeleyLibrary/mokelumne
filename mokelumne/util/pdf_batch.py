"""Shared scratch artifacts for a batched PDF creation run."""

import json
import shutil
from collections.abc import Iterable
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, TypedDict, cast

from mokelumne.util import pdf_report, pdf_utils, storage
from mokelumne.util.file_transfer import build_volume_path

DAG_ID = "create_pdfs"
MAX_DOCUMENTS = 10_000
MAX_BATCH_SIZE = 100
MAX_POLL_SECONDS = 48 * 60 * 60
SUCCESSFUL = {pdf_report.PUBLISHED, pdf_report.PDF_ALREADY_EXISTS}


class Settings(TypedDict):
    """Processing settings saved together with the ordered inventory."""

    source: str
    destination: str
    language: str
    max_resolution: int
    timeout_scaling_factor: float
    max_total_poll_time: int
    batch_size: int
    cleanup_after_successful_run: bool


class Snapshot(TypedDict):
    """Frozen inventory of immediate document directory names."""

    settings: Settings
    documents: list[str]


class BatchReport(TypedDict):
    """Small XCom reference to an iteration's report."""

    batch: int
    report: str
    finished: bool


def path_component(name: str) -> str:
    """Validate one directory name or run identifier."""
    if not name or name in {".", ".."} or any(char in name for char in "/\\\r\n\x00"):
        raise ValueError("Expected a single safe path component.")
    return name


def canonical(path: Path) -> Path:
    """Reject noncanonical paths and symlinks beneath an already resolved root."""
    if not path.is_absolute() or path.resolve() != path:
        raise ValueError("Unexpected symlink or noncanonical PDF path.")
    return path


def volume_directory(volume: str, subdirectory: str) -> Path:
    """Validate a directory under a configured asset volume."""
    root = storage.validate_path(volume, kind="volume").resolve()
    relative = Path(subdirectory)
    if ".." in relative.parts or "\n" in subdirectory or "\r" in subdirectory:
        raise ValueError("Invalid volume subdirectory.")
    return storage.validate_path(canonical(build_volume_path(str(root), subdirectory)))


def scratch_directory(base: str, run_id: str) -> Path:
    """Derive the run directory under the configured scratch root."""
    root = storage.validate_path(base, kind="run base").resolve()
    return canonical(root / DAG_ID / path_component(run_id))


def write_atomic(path: Path, content: str, *, replace: bool = False) -> bool:
    """Publish a complete file atomically and return whether it was written."""
    canonical(path).parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=path.parent) as directory:
        staged = Path(directory) / path.name
        staged.write_text(content, encoding="utf-8")
        if replace:
            staged.replace(path)
        else:
            try:
                path.hardlink_to(staged)
            except FileExistsError:
                return False
    return True


def read_json(path: Path) -> Any:
    """Read a JSON artifact from the expected canonical path."""
    return json.loads(canonical(path).read_text(encoding="utf-8"))


def save_snapshot(directory: Path, settings: Settings) -> Snapshot:
    """Discover once and reuse the immutable snapshot across retries."""
    path = canonical(directory / "snapshot.json")
    if not path.exists():
        source = canonical(Path(settings["source"]))
        pdf_utils.validate_source_structure(source, reject_symlinks=True)
        documents = [
            path_component(Path(item["source"]).name)
            for item in pdf_utils.discover_documents(source, reject_symlinks=True)
        ]
        if not 1 <= len(documents) <= MAX_DOCUMENTS:
            raise ValueError(f"PDF creation requires between 1 and {MAX_DOCUMENTS} documents.")
        snapshot: Snapshot = {"settings": settings, "documents": documents}
        write_atomic(path, json.dumps(snapshot))
    return load_snapshot(directory)


def load_snapshot(directory: Path) -> Snapshot:
    """Load the immutable snapshot."""
    snapshot: Snapshot = read_json(directory / "snapshot.json")
    return snapshot


def batch_count(snapshot: Snapshot) -> int:
    """Return the number of batches in the snapshot."""
    size = snapshot["settings"]["batch_size"]
    return (len(snapshot["documents"]) + size - 1) // size


def batch_directory(directory: Path, batch: int) -> Path:
    """Derive the shared scratch directory for a batch number."""
    if not 1 <= batch <= MAX_DOCUMENTS:
        raise ValueError("Invalid PDF batch number.")
    return canonical(directory / "batches" / f"{batch:05d}")


def document_names(snapshot: Snapshot, batch: int) -> list[str]:
    """Return the document names assigned to one batch."""
    width = snapshot["settings"]["batch_size"]
    names = snapshot["documents"][(batch - 1) * width:batch * width]
    if not names or len(set(names)) != len(names):
        raise ValueError("Invalid PDF batch membership.")
    return names


def work_item(source: str, name: str) -> pdf_utils.DocumentWorkItem:
    """Describe an immediate document directory and its expected output name."""
    return {"source": str(Path(source) / path_component(name)), "output": f"{name}.pdf"}


def prepare_manifest(
    directory: Path, batch: int, snapshot: Snapshot,
) -> list[pdf_utils.DocumentWorkItem]:
    """Write or validate a manifest, then return only that batch's mapping input."""
    names = document_names(snapshot, batch)
    manifest = batch_directory(directory, batch) / "manifest.txt"
    expected = "".join(f"{path_component(name)}\n" for name in names)
    write_atomic(manifest, expected)
    if canonical(manifest).read_text(encoding="utf-8") != expected:
        raise ValueError("PDF batch manifest does not match the discovery snapshot.")
    source = snapshot["settings"]["source"]
    documents = [work_item(source, name) for name in names]
    for document in documents:
        path = canonical(Path(document["source"]))
        if path.exists() and not path.is_dir():
            raise ValueError("PDF manifest entry is no longer a directory.")
    return documents


def document_result(
    document: pdf_utils.DocumentWorkItem, status: str, error: str,
) -> pdf_report.JobResult:
    """Build a report row for a document without a recorded outcome."""
    values = cast(dict, pdf_utils.DocumentStatus(document, status, error=error)["value"])
    return cast(pdf_report.JobResult, values | {"language": None})


def write_batch_report(
    directory: Path, batch: int, execution: str, snapshot: Snapshot,
    results: Iterable[pdf_report.JobResult],
) -> BatchReport:
    """Publish outcomes in manifest order and return a reference for the finalizer."""
    by_source = {result["document"]["source"]: result for result in results}
    source = snapshot["settings"]["source"]
    rows = []
    for name in document_names(snapshot, batch):
        document = work_item(source, name)
        rows.append(by_source.get(document["source"]) or document_result(
            document, pdf_report.UNKNOWN, "No outcome was recorded for the document.",
        ))
    report_dir = batch_directory(directory, batch) / "reports" / path_component(execution)
    report = report_dir / "report.json"
    write_atomic(report, json.dumps(rows), replace=True)
    return {"batch": batch, "report": str(report), "finished": batch == batch_count(snapshot)}


def collect_results(
    directory: Path, snapshot: Snapshot, started: Iterable[int], reports: Iterable[BatchReport],
) -> Iterable[pdf_report.JobResult]:
    """Read reports from active iterations and account for every planned document."""
    started_batches = set(started)
    references = {report["batch"]: report["report"] for report in reports}
    for batch in range(1, batch_count(snapshot) + 1):
        reference = references.get(batch)
        names = document_names(snapshot, batch)
        documents = [work_item(snapshot["settings"]["source"], name) for name in names]
        if reference:
            path = Path(reference)
            root = batch_directory(directory, batch) / "reports"
            if path.parent.parent != root or path.name != "report.json":
                raise ValueError("Unexpected PDF batch report location.")
            try:
                rows: list[pdf_report.JobResult] = read_json(path)
                if [row["document"] for row in rows] != documents or any(
                    not isinstance(row["status"], str) for row in rows
                ):
                    raise ValueError("PDF batch report does not match its manifest.")
            except (OSError, ValueError, TypeError, KeyError):
                yield from (
                    document_result(
                        doc, pdf_report.UNKNOWN, "The batch report is unavailable or invalid.",
                    )
                    for doc in documents
                )
            else:
                yield from rows
        elif batch in started_batches:
            yield from (
                document_result(
                    doc, pdf_report.UNKNOWN, "The iteration ended without a batch report.",
                )
                for doc in documents
            )
        else:
            yield from (
                document_result(doc, pdf_report.NOT_STARTED, "The planned batch did not start.")
                for doc in documents
            )


def publish_pdf(source: Path, destination: Path) -> bool:
    """Publish a checked PDF, returning False if a regular output already exists."""
    canonical(source)
    canonical(destination)
    with TemporaryDirectory(dir=destination.parent) as directory:
        staged = Path(directory) / destination.name
        shutil.copyfile(source, staged)
        try:
            destination.hardlink_to(staged)
        except FileExistsError:
            if not canonical(destination).is_file():
                raise
            return False
    return True
