"""Tests for the shared PDF batch manifest and path checks."""

from pathlib import Path

import pytest

from mokelumne.util import pdf_batch


@pytest.fixture
def batch_paths(tmp_path: Path) -> tuple[Path, Path]:
    """Create a source root and scratch parent for a single batch."""
    source = tmp_path / "source"
    source.mkdir()
    batch = pdf_batch.batch_directory(str(tmp_path), "manual__test")
    batch.parent.mkdir(parents=True)
    return source, batch


def test_manifest_keeps_order_and_survives_a_retry(batch_paths: tuple[Path, Path]) -> None:
    """Keep the original work items when a task retries with a changed listing."""
    source, batch = batch_paths
    documents = []
    for name in ("third", "first", "second"):
        document = source / name
        document.mkdir()
        documents.append({"source": str(document), "output": f"{name}.pdf"})

    manifest = pdf_batch.write_manifest(batch, documents)
    assert manifest.read_text(encoding="utf-8") == "third\nfirst\nsecond\n"
    assert pdf_batch.write_manifest(batch, documents[::-1]) == manifest
    assert pdf_batch.read_manifest(batch, str(manifest), source) == documents


def test_manifest_rejects_a_second_batch(batch_paths: tuple[Path, Path]) -> None:
    """Reject an oversized fixture without publishing a partial manifest."""
    source, batch = batch_paths
    documents = [{"source": str(source / str(index))} for index in range(4)]
    with pytest.raises(ValueError, match="one batch of up to 3 documents"):
        pdf_batch.write_manifest(batch, documents)
    assert not batch.exists()


def test_rejects_manifest_from_other_directory(batch_paths: tuple[Path, Path]) -> None:
    """Require the exact batch's manifest, even when the other file exists."""
    source, batch = batch_paths
    other_manifest = batch.parent / pdf_batch.MANIFEST_NAME
    other_manifest.write_text("first\n", encoding="utf-8")
    with pytest.raises(ValueError, match="Expected the manifest"):
        pdf_batch.read_manifest(batch, str(other_manifest), source)


@pytest.mark.parametrize("entry", ["../outside", "nested/document", "/outside", "link"])
def test_rejects_document_outside_source(batch_paths: tuple[Path, Path], entry: str) -> None:
    """Reject traversal, nested paths, and a symlink to an external document."""
    source, batch = batch_paths
    outside = source.parent / "outside"
    outside.mkdir()
    nested = source / "nested" / "document"
    nested.mkdir(parents=True)
    (source / "link").symlink_to(outside, target_is_directory=True)
    batch.mkdir()
    manifest = batch / pdf_batch.MANIFEST_NAME
    manifest.write_text(f"{entry}\n", encoding="utf-8")
    with pytest.raises(ValueError, match="immediate source subdirectories"):
        pdf_batch.read_manifest(batch, str(manifest), source)


def test_rejects_symlinked_manifest(batch_paths: tuple[Path, Path]) -> None:
    """Reject a manifest redirected to a file outside the batch directory."""
    source, batch = batch_paths
    batch.mkdir()
    other_manifest = batch.parent / "elsewhere.txt"
    other_manifest.write_text("first\n", encoding="utf-8")
    manifest = batch / pdf_batch.MANIFEST_NAME
    manifest.symlink_to(other_manifest)
    with pytest.raises(ValueError, match="Unsafe PDF batch scratch path"):
        pdf_batch.read_manifest(batch, str(manifest), source)


def test_rejects_subdirectory_outside_volume(tmp_path: Path) -> None:
    """A volume-relative path cannot escape by traversal or symlink."""
    allowed = tmp_path / "volume"
    allowed.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    (allowed / "link").symlink_to(outside, target_is_directory=True)

    for subdirectory in ("../outside", "link"):
        with pytest.raises(ValueError, match="within its configured volume"):
            pdf_batch.volume_directory(str(allowed), subdirectory)


def test_rejects_traversal_in_parent_run_id(tmp_path: Path) -> None:
    """Keep run-derived directories within the expected scratch namespace."""
    with pytest.raises(ValueError, match="Invalid PDF parent run ID"):
        pdf_batch.batch_directory(str(tmp_path), "../unexpected")
