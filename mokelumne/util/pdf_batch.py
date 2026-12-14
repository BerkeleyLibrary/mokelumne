"""Shared scratch paths and files for a single PDF batch."""

from __future__ import annotations

import errno
import json
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING, Any

from mokelumne.util import storage
from mokelumne.util.file_transfer import build_volume_path

if TYPE_CHECKING:
    from mokelumne.util.pdf_utils import DocumentWorkItem

PARENT_DAG_ID = "create_pdfs"
CHILD_DAG_ID = "_create_pdfs__process_batch"
MANIFEST_NAME = "manifest.txt"
REPORT_NAME = "report.json"
MAX_DOCUMENTS = 3


def volume_directory(volume: str, subdirectory: str) -> Path:
    """Resolve an existing directory within an allowed volume.

    :param str volume: Root volume selected in the DAG parameters.
    :param str subdirectory: Relative directory supplied for this run.
    :returns: The validated directory.
    :rtype: Path
    """
    directory = build_volume_path(volume, subdirectory).resolve()
    if ".." in Path(subdirectory).parts or not directory.is_relative_to(Path(volume).resolve()):
        raise ValueError("Subdirectory must stay within its configured volume.")
    return storage.validate_path(directory)


def checked_scratch_path(path: Path) -> Path:
    """Reject noncanonical paths and symlinks within shared scratch.

    :param Path path: Expected absolute path under the resolved scratch root.
    :returns: The checked path.
    :rtype: Path
    """
    if path.resolve() != path:
        raise ValueError(f"Unsafe PDF batch scratch path: {path}")
    return path


def batch_directory(scratch_base: str, parent_run_id: str) -> Path:
    """Derive the first batch directory, named for its child run.

    :param str scratch_base: Configured shared scratch root.
    :param str parent_run_id: Run ID of the parent DAG.
    :returns: The expected batch directory, which may not yet exist.
    :rtype: Path
    """
    if parent_run_id in {"", ".", ".."} or Path(parent_run_id).name != parent_run_id:
        raise ValueError("Invalid PDF parent run ID.")
    scratch = storage.validate_path(scratch_base, kind="run base").resolve()
    parent_digest = sha256(parent_run_id.encode()).hexdigest()
    return checked_scratch_path(
        scratch / PARENT_DAG_ID / parent_run_id / "batches" / f"batch__{parent_digest}__1"
    )


def write_manifest(batch: Path, documents: list[DocumentWorkItem]) -> Path:
    """Publish an ordered manifest once, including across task retries.

    :param Path batch: The expected batch directory.
    :param list[DocumentWorkItem] documents: The discovered PDF work items.
    :returns: The manifest path.
    :rtype: Path
    """
    manifest = checked_scratch_path(batch / MANIFEST_NAME)
    if manifest.is_file():
        return manifest

    if not 1 <= len(documents) <= MAX_DOCUMENTS:
        raise ValueError(f"This workflow accepts one batch of up to {MAX_DOCUMENTS} documents.")
    names = [Path(document["source"]).name for document in documents]
    if any("\n" in name or "\r" in name for name in names):
        raise ValueError("PDF document directory names must fit on one manifest line.")

    with TemporaryDirectory(dir=batch.parent) as temporary:
        staged = Path(temporary) / batch.name
        staged.mkdir()
        (staged / MANIFEST_NAME).write_text("".join(f"{name}\n" for name in names), encoding="utf-8")
        try:
            staged.rename(batch)
        except OSError as exc:
            if exc.errno not in (errno.EEXIST, errno.ENOTEMPTY) or not checked_scratch_path(manifest).is_file():
                raise
    return manifest


def read_manifest(batch: Path, manifest_file: str, source: Path) -> list[DocumentWorkItem]:
    """Load the expected manifest and validate its immediate source subdirectories.

    :param Path batch: The expected batch directory.
    :param str manifest_file: Manifest path supplied by the parent.
    :param Path source: The validated and resolved source directory.
    :returns: The document work items in manifest order.
    :rtype: list[DocumentWorkItem]
    """
    manifest = checked_scratch_path(batch / MANIFEST_NAME)
    if Path(manifest_file) != manifest or not manifest.is_file():
        raise ValueError("Expected the manifest in this PDF batch directory.")
    names = manifest.read_text(encoding="utf-8").removesuffix("\n").split("\n")
    if not 1 <= len(names) <= MAX_DOCUMENTS or len(set(names)) != len(names):
        raise ValueError("Invalid PDF manifest size or duplicate document directories.")

    documents = []
    for name in names:
        directory = source / name
        if Path(name).name != name or name in {"", ".", ".."} or directory.resolve() != directory:
            raise ValueError("Manifest entries must be immediate source subdirectories.")
        if not directory.is_dir():
            raise ValueError(f"PDF document directory does not exist: {directory}")
        documents.append({"source": str(directory), "output": f"{name}.pdf"})
    return documents


def write_report(batch: Path, results: list[dict[str, Any]]) -> None:
    """Publish the complete report with an atomic rename on shared scratch.

    :param Path batch: The expected batch directory.
    :param list[dict[str, Any]] results: The document outcomes in manifest order.
    """
    report = checked_scratch_path(batch / REPORT_NAME)
    with TemporaryDirectory(dir=batch) as temporary:
        staged = Path(temporary) / report.name
        staged.write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
        staged.replace(report)
