"""Manifests, dispatch records and reports shared by PDF creation workers."""

import json
from collections.abc import Callable
from hashlib import sha256
from itertools import batched
from pathlib import Path
from tempfile import TemporaryDirectory

from mokelumne.util import pdf_utils, storage
from mokelumne.util.pdf_report import JobResult
from mokelumne.util.file_transfer import build_volume_path
from mokelumne.util.pdf_creation_cleanup_utils import validate_cleanup_directory

PARENT_DAG = "create_pdfs"
CHILD_DAG = "_create_pdfs__process_batch"
TERMINAL = {"success", "failed"}
ACCEPTED = {pdf_utils.DocumentStatus.PUBLISHED, pdf_utils.DocumentStatus.PDF_ALREADY_EXISTS}
PROCESSING_PARAMS = (
    "source_volume", "source_subdirectory", "destination_volume", "destination_subdirectory",
    "language", "max_resolution", "max_poll_interval", "max_total_poll_time",
)


def volume_directory(volume: str, subdirectory: str) -> Path:
    """Resolve a source or destination within its configured volume."""
    path = build_volume_path(volume, subdirectory).resolve()
    if not path.is_relative_to(Path(volume).resolve()):
        raise ValueError(f"Path outside volume {volume}: {subdirectory}")
    return storage.validate_path(path)


def parent_directory(scratch_base: str, parent_run_id: str) -> Path:
    """Validate the parent directory even when it has yet to be created."""
    path = Path(scratch_base).resolve() / parent_run_id
    validate_cleanup_directory(str(path), scratch_base, parent_run_id)
    return path


def child_run_id(parent_run_id: str, batch_number: int) -> str:
    """Build a deterministic Airflow run ID within its length limit."""
    digest = sha256(parent_run_id.encode()).hexdigest()
    return f"batch__{digest}__{batch_number:06d}"


def batch_directory(parent: Path, number: int) -> Path:
    """Return the batch directory, rejecting symlinks anywhere below scratch."""
    path = parent / "batches" / child_run_id(parent.name, number)
    if path.resolve() != path:
        raise ValueError(f"Unsafe batch directory: {path}")
    return path


def write_manifests(parent: Path, source: Path, size: int, map_limit: int) -> int:
    """Publish the entire ordered discovery snapshot once, returning only its batch count."""
    if not 1 <= size <= map_limit:
        raise ValueError(f"batch_size must be between 1 and {map_limit}")
    batches = parent / "batches"
    if batches.is_symlink():
        raise ValueError(f"Unsafe batches directory: {batches}")
    if not batches.exists():
        documents = pdf_utils.discover_documents(source)
        with TemporaryDirectory(dir=parent) as staging:
            staged = Path(staging) / "batches"
            staged.mkdir()
            number = 0
            for number, group in enumerate(batched(documents, size), start=1):
                directory = staged / child_run_id(parent.name, number)
                directory.mkdir()
                names = [Path(item["source"]).name for item in group]
                if any(name.splitlines() != [name] for name in names):
                    raise ValueError("A document name contains a line break")
                (directory / "manifest.txt").write_text(
                    "".join(f"{name}\n" for name in names), encoding="utf-8",
                )
            (staged / "count").write_text(str(number), encoding="ascii")
            try:
                staged.rename(batches)
            except OSError:
                if not batches.is_dir() or batches.is_symlink():
                    raise
    return int((batches / "count").read_text(encoding="ascii"))


def _manifest_names(manifest: Path) -> list[str]:
    """Read only a regular manifest file in shared scratch."""
    if manifest.is_symlink() or not manifest.is_file():
        raise ValueError(f"Missing or unsafe manifest: {manifest}")
    return manifest.read_text(encoding="utf-8").splitlines()


def read_documents(directory: Path, manifest_file: str, source: Path,
                   map_limit: int) -> list[pdf_utils.DocumentWorkItem]:
    """Read one batch, validating the manifest and each source before mapping."""
    manifest = Path(manifest_file)
    if not manifest.is_absolute() or manifest.resolve() != directory / "manifest.txt":
        raise ValueError(f"Unexpected manifest path: {manifest}")
    names = _manifest_names(manifest)
    if not 1 <= len(names) <= map_limit or len(set(names)) != len(names):
        raise ValueError("Invalid batch manifest size or duplicate documents")
    documents = []
    for name in names:
        path = source / name
        if (not name or Path(name).name != name or path.resolve() != path
                or path.parent != source or not path.is_dir()):
            raise ValueError(f"Unexpected document directory: {name!r}")
        documents.append({"source": str(path), "output": f"{name}.pdf"})
    return documents


def _read_report(directory: Path) -> dict[str, JobResult]:
    """Index a child report by source directory for comparison with its manifest."""
    report = directory / "report.json"
    if report.is_symlink():
        raise ValueError(f"Unsafe report path: {report}")
    reported: dict[str, JobResult] = {}
    rows = json.loads(report.read_text(encoding="utf-8"))
    if not isinstance(rows, list):
        raise ValueError("Expected a list of document results")
    for row in rows:
        path = row["document"]["source"]
        if path in reported or not isinstance(row["status"], str):
            raise ValueError("Invalid or duplicate document result")
        reported[path] = JobResult(
            document=row["document"], status=row["status"], job_id=row.get("job_id"),
            date_done=row.get("date_done"), output_path=row.get("output_path"),
            error=row.get("error"),
        )
    return reported


def _batch_outcome(directory: Path, number: int,
                   issues: list[str]) -> tuple[str, dict[str, JobResult]]:
    """Recover dispatch and report independently so missing results retain the child state."""
    dispatch = directory / "dispatch.json"
    state = "unconfirmed"
    reported: dict[str, JobResult] = {}
    try:
        if dispatch.is_symlink():
            raise ValueError(f"Unsafe dispatch record: {dispatch}")
        if dispatch.exists():
            state = json.loads(dispatch.read_text(encoding="utf-8"))["state"]
            reported = _read_report(directory)
        else:
            state = "never dispatched"
    except (OSError, ValueError, TypeError, KeyError) as exc:
        issues.append(f"Batch {number} has missing or unreadable results: {exc}")
    if state != "success":
        issues.append(f"Batch {number}: {state}")
    return state, reported


def collect_results(parent: Path, count: int, source: Path) -> tuple[list[JobResult], list[str]]:
    """Reconcile child reports against ordered manifests and retain partial results."""
    rows: list[JobResult] = []
    issues: list[str] = []
    for number in range(1, count + 1):
        try:
            directory = batch_directory(parent, number)
            names = _manifest_names(directory / "manifest.txt")
        except (OSError, ValueError) as exc:
            issues.append(f"Batch {number} has an unreadable manifest: {exc}")
            continue

        state, reported = _batch_outcome(directory, number, issues)
        missing = 0
        for name in names:
            path = str(source / name)
            row = reported.pop(path, None)
            if row is None:
                missing += 1
                row = JobResult(
                    document={"source": path, "output": f"{name}.pdf"},
                    status="NOT_DISPATCHED" if state == "never dispatched" else "UNKNOWN",
                    job_id=None, date_done=None, output_path=None, error=None,
                )
            rows.append(row)
        if missing and state != "never dispatched":
            issues.append(f"Batch {number} has {missing} document(s) with unknown outcomes")
        if reported:
            issues.append(f"Batch {number} reported documents outside its manifest")
    return rows, issues


def _jobs_finished(directory: Path) -> bool:
    """Require readable workspaces and confirmed completion of every submitted job."""
    work = directory / "work"
    if work.is_symlink():
        return False
    if not work.exists():
        return True
    for workspace in work.iterdir():
        record = workspace / pdf_utils.JOB_RECORD
        if workspace.is_symlink() or record.is_symlink():
            return False
        if record.exists() and not pdf_utils.job_finished(record):
            return False
    return True


def _children_terminal(directories: list[Path], count_runs: Callable[..., int]) -> bool:
    """Include queued runs and require positive terminal evidence for attempted dispatches."""
    children = [directory.name for directory in directories]
    if count_runs(dag_id=CHILD_DAG, run_ids=children, states=["queued", "running"]):
        return False
    dispatched = [directory.name for directory in directories
                  if (directory / "dispatch.json").is_file()]
    return not dispatched or count_runs(
        dag_id=CHILD_DAG, run_ids=dispatched, states=sorted(TERMINAL),
    ) == len(dispatched)


def scratch_idle(parent: Path, count_runs: Callable[..., int]) -> bool:
    """Check child runs and durable OCR submissions immediately before cleanup."""
    root = parent / "batches"
    if not root.exists() and not root.is_symlink():
        return not any(parent.iterdir())  # Validation failed before preparing any batches.
    if root.is_symlink() or (root / "count").is_symlink() or not (root / "count").is_file():
        return False
    count = int((root / "count").read_text(encoding="ascii"))
    if sum(1 for entry in root.iterdir() if entry.name != "count") != count:
        return False
    for numbers in batched(range(1, count + 1), 50):
        directories = [batch_directory(parent, number) for number in numbers]
        if not (all(directory.is_dir() for directory in directories)
                and _children_terminal(directories, count_runs)
                and all(_jobs_finished(directory) for directory in directories)):
            return False
    return True
