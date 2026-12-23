"""Provides storage management routines."""

import os
import stat
from collections.abc import Iterable
from itertools import islice
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Optional, List

SOURCE_VOLUMES = [
    "/srv/lpsdata4",
    "/srv/dcushare",
    "/srv/lpsdata2",
    "/srv/ealdata",
    "/srv/rohoshare",
]

DESTINATION_VOLUMES = [
    "/srv/pa",
    "/srv/da",
]

def storage_dir(base_dir: Optional[str] = None) -> Path:
    """Retrieve the base directory path to use for storage."""
    if not base_dir:
        base_dir = os.environ.get("MOKELUMNE_TIND_DOWNLOAD", "/opt/airflow/download")
    storage_path = Path(base_dir)
    storage_path.mkdir(parents=True, exist_ok=True)
    return storage_path


def run_dir(run_id: str, base_dir: Optional[str] = None) -> Path:
    """Retrieve the directory path to use for a given run's storage.

    :note: As a side effect, calling this method will create the directory if it
    does not already exist.  It is immediately usable for storage upon return."""
    run_path = storage_dir(base_dir=base_dir) / run_id
    run_path.mkdir(exist_ok=True)
    return run_path


def record_dir(record_id: str) -> Path:
    """Retrieve the directory path to use for a given record during a given run."""
    record_path = storage_dir() / "tind_records" / record_id[0:2] / record_id
    record_path.mkdir(exist_ok=True, parents=True)
    return record_path


def validate_path(path: str | Path, kind: str | None = None) -> Path:
    """
    Validate that a given path exists and is a directory.

    :param path: The path to validate.
    :type path: str | Path
    :param kind: The kind of path to be verified (used in exception messages).
    :type kind: str | None
    :returns: The validated and normalized path name.
    :rtype: Path
    """

    if isinstance(path, str):
        path = Path(path)

    label = str(kind or "specified").capitalize()

    if not path.exists():
        raise FileNotFoundError(
            " ".join([label, "directory does not exist:", str(path)])
        )

    if not path.is_dir():
        raise ValueError(
            " ".join([label, "path is not a directory:", str(path)])
        )

    return path


def regular_file_exists(path: Path) -> bool:
    """Check whether a path exists as a regular file, rejecting other file types.

    :param Path path: File to check without following a final symlink.
    :returns: Whether the file exists.
    :rtype: bool
    """
    try:
        mode = path.lstat().st_mode
    except FileNotFoundError:
        return False
    if not stat.S_ISREG(mode):
        raise ValueError(f"Expected a regular file: {path}")
    return True


def _manifest_directory(root: Path, name: str) -> Path:
    """Resolve a manifest entry to an immediate, non-symlinked child of the root.

    :param Path root: Canonical source directory.
    :param str name: Single directory name from the manifest.
    :returns: The path to the manifest entry.
    :rtype: Path
    """
    if name in {"", ".", ".."} or any(char in name for char in "/\x00\r\n"):
        raise ValueError(f"Invalid directory name in manifest: {name!r}")
    path = root / name
    if path.is_symlink():
        raise ValueError(f"Symlinked directory in manifest: {path}")
    return path


def write_directory_manifest(
    path: Path, root: Path, names: Iterable[str], *, allow_empty: bool = False,
) -> None:
    """Publish a UTF-8 directory manifest once, even if two attempts race.

    :param Path path: Destination manifest file on shared storage.
    :param Path root: Directory whose immediate children are listed.
    :param Iterable[str] names: Directory names in processing order.
    :param bool allow_empty: Whether to allow a manifest with no directory names.
    """
    root = root.resolve()
    entries = [_manifest_directory(root, name).name for name in names]
    if (not entries and not allow_empty) or len(entries) != len(set(entries)):
        raise ValueError("Expected a nonempty manifest with unique directory names")

    with TemporaryDirectory(dir=path.parent) as temp_dir:
        staged = Path(temp_dir) / path.name
        staged.write_text("".join(f"{name}\n" for name in entries), encoding="utf-8")
        try:
            path.hardlink_to(staged)
        except FileExistsError:
            if not regular_file_exists(path):
                raise


def read_directory_manifest(
    path: Path, root: Path, *, offset: int = 0, limit: int | None = None,
    allow_empty: bool = False,
) -> tuple[list[Path], int, bool]:
    """Read a directory manifest or resume reading one at a previous byte offset.

    :param Path path: An immutable UTF-8 manifest containing one directory name per line.
    :param Path root: Directory whose immediate children are listed.
    :param int offset: Byte offset to resume reading from.
    :param limit: Maximum number of entries to read, or None for the entire manifest.
    :type limit: int | None
    :param bool allow_empty: Whether to allow reading an empty manifest at offset zero.
    :returns: Directory paths, the next byte offset, and whether the reader reached EOF.
    :rtype: tuple[list[Path], int, bool]
    """
    if not regular_file_exists(path):
        raise FileNotFoundError(f"Directory manifest does not exist: {path}")

    root = root.resolve()
    with path.open("rb") as lines:
        lines.seek(offset)
        entries = [
            _manifest_directory(root, line.decode("utf-8").removesuffix("\n"))
            for line in islice(lines, limit)
        ]
        next_offset = lines.tell()
        at_end = not lines.read(1)

    empty_manifest = allow_empty and next_offset == 0 and at_end
    if (not entries and not empty_manifest) or len(entries) != len(set(entries)):
        raise ValueError("Expected a nonempty manifest with unique directory names")
    return entries, next_offset, at_end


def get_assets_volumes(include_fixtures: bool = False) -> List[str]:
    """
    Get a list of "assets" volumes (like DA and PA) for use as Dag Params.

    :param include_fixtures: Determines whether a fixtures directory is exposed
        in the list of assets volumes.
    :type include_fixtures: bool
    :returns: Paths for the "assets" volumes.
    :rtype: List[str]
    """
    if include_fixtures:
        return DESTINATION_VOLUMES + ["/opt/airflow/test/fixtures"]

    return DESTINATION_VOLUMES
