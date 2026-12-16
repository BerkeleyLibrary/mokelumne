"""Provides storage management routines."""

import os

from pathlib import Path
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


def is_path_component(name: str) -> bool:
    """Check whether a name is a single directory or file name.

    :param str name: The name to check.
    :returns: Whether the name can be used as a single path component.
    :rtype: bool
    """
    return name not in {"", ".", ".."} and Path(name).name == name


def validate_canonical_path(path: Path) -> Path:
    """Require an absolute path that matches its resolved form.

    :param Path path: The expected path, which may be missing.
    :returns: The validated path.
    :rtype: Path
    """
    if path.resolve() != path:
        raise ValueError(f"Unsafe storage path: {path}")
    return path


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
