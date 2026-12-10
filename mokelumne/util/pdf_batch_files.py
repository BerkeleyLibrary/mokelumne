"""Shared scratch files for parent and child PDF creation runs."""

import hashlib
import json
from collections.abc import Iterator
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory
from typing import Any

PARENT_DAG_ID = "create_pdfs"
BATCH_DAG_ID = "_create_pdfs__process_batch"
MANIFEST = "manifest.txt"
DISPATCH = "dispatch.json"
RESULTS = "results.json"
OCR_JOB = "ocr-job.json"
PROCESSING = "processing.json"
TERMINAL_STATES = ("success", "failed")


def parent_directory(base: Path, run_id: str) -> Path:
    """Return the validated scratch directory for a parent run."""
    if not run_id or Path(run_id).name != run_id or run_id in (".", ".."):
        raise ValueError("Invalid PDF creation run ID")
    return checked_path(base.resolve() / run_id)


def checked_path(path: Path) -> Path:
    """Require a canonical scratch path with no symlink components."""
    if not path.is_absolute() or path.resolve() != path:
        raise ValueError(f"Unsafe PDF creation scratch path: {path}")
    return path


def child_run_id(parent_run_id: str, batch_number: int) -> str:
    """Identify a batch consistently across attempts to dispatch it."""
    parent_key = hashlib.sha256(parent_run_id.encode()).hexdigest()
    return f"batch__{batch_number:05d}__{parent_key}"


def write_text(path: Path, content: str) -> None:
    """Publish a complete file in its destination directory."""
    with NamedTemporaryFile(
        mode="w", encoding="utf-8", dir=path.parent, delete=False,
    ) as temporary:
        temporary_path = Path(temporary.name)
        try:
            temporary.write(content)
            temporary.close()
            temporary_path.replace(path)
        finally:
            temporary_path.unlink(missing_ok=True)


def write_batches(
    parent: Path, documents: list[str], batch_size: int, processing: dict[str, Any],
) -> None:
    """Publish the complete ordered batch plan with a single directory rename."""
    parent.mkdir(exist_ok=True)
    batches = checked_path(parent / "batches")
    if batches.exists():
        return
    if not documents or any("\n" in document or "\r" in document for document in documents):
        raise ValueError("A PDF batch needs documents with newline-free paths")
    with TemporaryDirectory(dir=parent) as temporary:
        plan = Path(temporary) / "batches"
        plan.mkdir()
        (plan / PROCESSING).write_text(json.dumps(processing), encoding="utf-8")
        for number, start in enumerate(range(0, len(documents), batch_size), start=1):
            batch = plan / child_run_id(parent.name, number)
            batch.mkdir()
            (batch / MANIFEST).write_text(
                "\n".join(documents[start:start + batch_size]) + "\n", encoding="utf-8",
            )
        try:
            plan.rename(batches)
        except OSError:
            if not batches.is_dir():
                raise


def batch_directories(parent: Path) -> Iterator[Path]:
    """Yield planned batches in dispatch order."""
    batches = checked_path(parent / "batches")
    yield from (checked_path(path) for path in sorted(batches.glob("batch__*")))


def read_manifest(manifest: Path) -> list[str]:
    """Read the ordered source paths in a batch manifest."""
    return checked_path(manifest).read_text(encoding="utf-8").removesuffix("\n").split("\n")


def read_batch(
    batch: Path, manifest: str, source: Path, map_limit: int,
) -> list[dict[str, str]]:
    """Load a dispatched batch containing immediate, non-symlink source directories."""
    expected = checked_path(batch / MANIFEST)
    dispatched = checked_path(batch / DISPATCH).is_file()
    if Path(manifest) != expected or not expected.is_file() or not dispatched:
        raise ValueError("Expected the manifest for a dispatched PDF batch")
    documents = read_manifest(expected)
    if not 1 <= len(documents) <= map_limit or len(set(documents)) != len(documents):
        raise ValueError("Invalid PDF batch manifest length or duplicate paths")
    work_items = []
    for document in map(Path, documents):
        if document.parent != source or document.resolve() != document or not document.is_dir():
            raise ValueError(f"Invalid document directory in PDF batch: {document}")
        work_items.append({"source": str(document), "output": f"{document.name}.pdf"})
    return work_items
