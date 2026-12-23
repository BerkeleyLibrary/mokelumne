"""Tests for the directory manifest used by PDF creation."""

from pathlib import Path

import pytest

from mokelumne.util import storage


def test_manifest_preserves_order_and_resumes_at_byte_offset(tmp_path: Path) -> None:
    """Keep the original snapshot and stop on a full batch containing the last entry."""
    manifest = tmp_path / "manifest.txt"
    storage.write_directory_manifest(manifest, tmp_path, ["café", "archives", "third", "fourth"])
    storage.write_directory_manifest(manifest, tmp_path, ["new document"])

    first, offset, at_end = storage.read_directory_manifest(manifest, tmp_path, limit=2)
    assert first == [tmp_path / "café", tmp_path / "archives"]
    assert not at_end

    last, next_offset, at_end = storage.read_directory_manifest(manifest, tmp_path, offset=offset, limit=2)
    assert last == [tmp_path / "third", tmp_path / "fourth"]
    assert next_offset == manifest.stat().st_size
    assert at_end


def test_empty_manifest_requires_opt_in_and_preserves_snapshot(tmp_path: Path) -> None:
    """Publish an empty snapshot explicitly and retain it when a later attempt has work."""
    pending = tmp_path / "pending.txt"
    with pytest.raises(ValueError, match="nonempty manifest"):
        storage.write_directory_manifest(pending, tmp_path, [])

    storage.write_directory_manifest(pending, tmp_path, [], allow_empty=True)
    storage.write_directory_manifest(pending, tmp_path, ["new document"])

    with pytest.raises(ValueError, match="nonempty manifest"):
        storage.read_directory_manifest(pending, tmp_path, limit=25)
    assert storage.read_directory_manifest(pending, tmp_path, limit=25, allow_empty=True) == ([], 0, True)


@pytest.mark.parametrize("contents", ["", "document\ndocument\n", "../outside\n", "nested/document\n"])
def test_manifest_rejects_invalid_entries(tmp_path: Path, contents: str) -> None:
    """Reject an empty, duplicate, or unsafe manifest when reusing a snapshot."""
    manifest = tmp_path / "manifest.txt"
    manifest.write_text(contents, encoding="utf-8")

    with pytest.raises(ValueError, match="manifest"):
        storage.read_directory_manifest(manifest, tmp_path)


def test_manifest_rejects_symlinks(tmp_path: Path) -> None:
    """Reject a symlink for either the manifest file or a listed directory."""
    real_manifest = tmp_path / "actual.txt"
    real_manifest.write_text("document\n", encoding="utf-8")
    manifest = tmp_path / "manifest.txt"
    manifest.symlink_to(real_manifest)
    with pytest.raises(ValueError, match="Expected a regular file"):
        storage.read_directory_manifest(manifest, tmp_path)

    (tmp_path / "document").symlink_to(tmp_path.parent, target_is_directory=True)
    with pytest.raises(ValueError, match="Symlinked directory in manifest"):
        storage.read_directory_manifest(real_manifest, tmp_path)
