"""Test document manifests and scratch retention across PDF batches."""

import json
from unittest.mock import Mock

import pytest

from mokelumne.util import pdf_batches as batches


def test_retry_keeps_original_manifests(pdf_batch_plan):
    """Retain the initial discovery snapshot after the source changes."""
    parent, source = pdf_batch_plan
    (source / "new").mkdir()
    (source / "new/page.jpg").touch()
    assert batches.write_manifests(parent, source, 2, 3) == 3
    assert [(batches.batch_directory(parent, n) / "manifest.txt").read_text()
            for n in (1, 2, 3)] == ["a\n", "b\n", "c\n"]


def test_child_rejects_manifest_outside_expected_directory(pdf_batch_plan):
    """Reject a manifest belonging to a sibling batch."""
    parent, source = pdf_batch_plan
    directory = batches.batch_directory(parent, 1)
    other = batches.batch_directory(parent, 2) / "manifest.txt"
    with pytest.raises(ValueError, match="Unexpected manifest"):
        batches.read_documents(directory, str(other), source, 3)


@pytest.mark.parametrize("entry", ["..", "../source/a", "/tmp", "missing", "link"])
def test_child_rejects_unsafe_source_entry(pdf_batch_plan, entry):
    """Reject document paths that are missing or resolve outside their immediate source."""
    parent, source = pdf_batch_plan
    (source / "link").symlink_to(parent, target_is_directory=True)
    directory = batches.batch_directory(parent, 1)
    manifest = directory / "manifest.txt"
    manifest.write_text(entry + "\n")
    with pytest.raises(ValueError, match="Unexpected document"):
        batches.read_documents(directory, str(manifest), source, 3)


def test_retention_preserves_active_child(pdf_batch_plan):
    """Retain the parent scratch while any child is active."""
    parent, _ = pdf_batch_plan
    assert not batches.scratch_idle(parent, Mock(return_value=1))


def test_retention_waits_for_quiabo_after_child_timeout(pdf_batch_plan, monkeypatch):
    """Recheck outstanding Quiabo work after Airflow has timed the child out."""
    parent, _ = pdf_batch_plan
    directory = batches.batch_directory(parent, 1)
    (directory / "dispatch.json").write_text('{"state":"failed"}')
    workspace = directory / "work/a"
    workspace.mkdir(parents=True)
    record = workspace / ".ocr-job.json"
    record.write_text('{"endpoint":"/jobs/test-job"}')
    monkeypatch.setenv("AIRFLOW_CONN_QUIABO_DEFAULT", "http://quiabo.test")
    response = Mock(status_code=200)
    send = Mock(return_value=response)
    monkeypatch.setattr("requests.Session.send", send)
    def count_runs(*, states, **_):
        return int("failed" in states)
    response.json.return_value = {"status": "STARTED"}
    assert not batches.scratch_idle(parent, count_runs)
    response.json.return_value = {"status": "SUCCESS"}
    assert batches.scratch_idle(parent, count_runs)
    assert send.call_args.args[0].url == "http://quiabo.test/jobs/test-job"
    assert json.loads(record.read_text())["finished"]


def test_retention_preserves_unconfirmed_submission(pdf_batch_plan):
    """Retain scratch when the job submission response was lost."""
    parent, _ = pdf_batch_plan
    workspace = batches.batch_directory(parent, 1) / "work/a"
    workspace.mkdir(parents=True)
    (workspace / ".ocr-job.json").touch()
    assert not batches.scratch_idle(parent, Mock(return_value=0))


def test_volume_directory_rejects_symlink_escape(tmp_path):
    """Resolve source and destination subdirectories within the selected volume."""
    volume = tmp_path / "volume"
    volume.mkdir()
    (volume / "outside").symlink_to(tmp_path, target_is_directory=True)
    with pytest.raises(ValueError, match="outside volume"):
        batches.volume_directory(str(volume), "outside")
