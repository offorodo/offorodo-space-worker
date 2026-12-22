"""Export, backup and restore scenarios against the in-process MOCK API."""

from __future__ import annotations

import io
import json
import zipfile

import pytest

from conftest import VAULT, make_job
from fakes import FakeApi, sha
from offorodo_worker import pipeline
from offorodo_worker.cli import main
from offorodo_worker.context import JobContext
from offorodo_worker.errors import CorruptArchive, RetryableError
from offorodo_worker.index import FileIndex
from offorodo_worker.runner import EXIT_JOB_FAILED, EXIT_OK

pytestmark = pytest.mark.mock_integration

FILES = {k: v for k, v in VAULT.items() if v is not None}
FOLDERS = {"notes", "attachments", ".obsidian", "empty", "unicode"}


def seeded(files=None) -> FakeApi:
    api = FakeApi()
    api.store = dict(files if files is not None else FILES)
    api.folders = set(FOLDERS)
    return api


def read_zip(data: bytes):
    with zipfile.ZipFile(io.BytesIO(data)) as zf:
        assert zf.testzip() is None
        files = {i.filename: zf.read(i) for i in zf.infolist() if not i.is_dir()}
        folders = {i.filename.rstrip("/") for i in zf.infolist() if i.is_dir()}
        names = [i.filename for i in zf.infolist()]
    return files, folders, names


# -- export ---------------------------------------------------------------------------------------
def test_export_reconstructs_the_vault_exactly(run_worker):
    api = seeded()
    api.enqueue(make_job("vault_export"))
    assert run_worker(api) == EXIT_OK
    [result] = api.completed
    archive = api.artifacts[result["archive_artifact"]]
    files, folders, names = read_zip(archive)
    assert files == FILES  # hidden files, .obsidian, CRLF Markdown, binaries: byte-exact
    assert folders == FOLDERS  # hierarchy incl. the empty folder
    assert names == sorted(names)
    assert not any(n.startswith("/") or ".." in n.split("/") for n in names)
    assert result["archive_sha256"] == sha(archive) and result["archive_bytes"] == len(archive)
    assert result["files_in_archive"] == len(FILES) and result["files_total"] == len(FILES)
    manifest = api.artifacts[result["manifest_artifact"]]
    assert sha(manifest) == result["manifest_sha256"]
    rows = [json.loads(x) for x in manifest.decode().splitlines()[1:]]
    assert {r["path"]: r["sha256"] for r in rows if r["kind"] == "file"} == {
        p: sha(d) for p, d in FILES.items()
    }


def test_export_refuses_to_publish_if_a_download_is_corrupt(run_worker):
    api = seeded()
    api.tamper_download = {"notes/a.md"}  # storage keeps returning wrong bytes
    api.enqueue(make_job("vault_export"))
    assert run_worker(api) == EXIT_JOB_FAILED
    assert not api.completed and not api.artifacts
    [failure] = api.failed
    assert failure["retryable"] is True
    assert failure["details"]["failures"][0][0] == "notes/a.md"


def test_export_resume_only_refetches_what_failed(run_worker):
    api = seeded()
    api.path_faults["notes/b.md"] = [RetryableError("storage hiccup")] * 3
    api.enqueue(make_job("vault_export"))
    assert run_worker(api) == EXIT_JOB_FAILED and not api.artifacts
    api.requeue()
    assert run_worker(api) == EXIT_OK
    assert all(n == 1 for n in api.download_count.values())  # nothing downloaded twice
    files, _, _ = read_zip(api.artifacts[api.completed[0]["archive_artifact"]])
    assert files == FILES


def test_export_rejects_unsafe_stored_paths(run_worker):
    api = seeded({"ok.md": b"x", "../escape.md": b"pwn"})
    api.enqueue(make_job("vault_export"))
    assert run_worker(api) == EXIT_JOB_FAILED
    assert api.failed[0]["retryable"] is False and not api.artifacts


def test_export_fails_if_the_api_stores_something_different(run_worker):
    api = seeded()
    api.tamper_artifact_sha = True
    api.enqueue(make_job("vault_export"))
    assert run_worker(api) == EXIT_JOB_FAILED
    assert not api.completed and api.failed[0]["retryable"] is True


def test_verify_zip_catches_a_modified_archive(settings, tmp_path):
    api = seeded()
    ctx = JobContext(settings=settings, api=api, job=make_job("vault_export"), job_dir=tmp_path)
    index = FileIndex(tmp_path / "i.sqlite")
    pipeline.collect_entries(ctx, index)
    good = tmp_path / "good.zip"
    with zipfile.ZipFile(good, "w") as zf:
        for e in index.iter_all():
            if e.kind == "folder":
                zf.writestr(e.path + "/", b"")
            else:
                zf.writestr(e.path, api.store[e.path])
    assert pipeline.verify_zip(ctx, index, good) == (len(FILES), len(FOLDERS))
    bad = tmp_path / "bad.zip"
    with zipfile.ZipFile(bad, "w") as zf:
        for e in index.iter_all():
            if e.kind == "folder":
                zf.writestr(e.path + "/", b"")
            else:
                zf.writestr(e.path, b"TAMPERED" if e.path == "notes/b.md" else api.store[e.path])
    with pytest.raises(CorruptArchive, match=r"notes/b\.md"):
        pipeline.verify_zip(ctx, index, bad)
    missing = tmp_path / "missing.zip"
    with zipfile.ZipFile(missing, "w") as zf:
        zf.writestr("only.md", b"x")
    with pytest.raises(CorruptArchive):
        pipeline.verify_zip(ctx, index, missing)


# -- backup ---------------------------------------------------------------------------------------
def test_full_backup_is_verified_and_has_a_manifest(run_worker):
    api = seeded()
    api.enqueue(make_job("backup", {"mode": "full"}))
    assert run_worker(api) == EXIT_OK
    [result] = api.completed
    assert result["kind"] == "backup"
    files, folders, _ = read_zip(api.artifacts[result["archive_artifact"]])
    assert files == FILES and folders == FOLDERS
    header = json.loads(api.artifacts[result["manifest_artifact"]].decode().splitlines()[0])
    assert header["kind"] == "backup" and header["mode"] == "full" and header["files"] == len(FILES)


@pytest.mark.parametrize(
    "config",
    [{"mode": "incremental"}, {"mode": "sometimes"}, {"mode": "full", "oops": 1}],
)
def test_backup_config_is_validated(run_worker, config):
    api = seeded()
    api.enqueue(make_job("backup", config))
    run_worker(api)
    assert api.failed[0]["retryable"] is False and not api.artifacts


def test_incremental_backup_stores_only_changed_files_but_lists_everything(run_worker):
    api = seeded()
    api.exclude_from_export = {p for p in FILES if p != "notes/b.md"}
    api.enqueue(make_job("backup", {"mode": "incremental", "base_backup_id": "base1"}))
    assert run_worker(api) == EXIT_OK
    [result] = api.completed
    files, _, _ = read_zip(api.artifacts[result["archive_artifact"]])
    assert set(files) == {"notes/b.md"}
    rows = [json.loads(x) for x in api.artifacts[result["manifest_artifact"]].decode().splitlines()]
    listed = {r["path"]: r for r in rows[1:] if r["kind"] == "file"}
    assert set(listed) == set(FILES)
    assert listed["notes/a.md"]["include"] is False and "include" not in listed["notes/b.md"]
    assert all(r["sha256"] for r in listed.values()) and listed["notes/b.md"]["version"] == 1


# -- restore --------------------------------------------------------------------------------------
def _backup_chain(run_worker):
    """A full backup of vault state 1, then an incremental backup of state 2."""
    api = seeded()
    api.enqueue(make_job("backup", {"mode": "full"}, job_id="b1"))
    assert run_worker(api) == EXIT_OK
    full = api.completed[-1]
    state1 = dict(api.store)
    api.store["notes/b.md"] = b"# B changed\n"
    api.store["new/c.md"] = b"brand new"
    api.folders.add("new")
    api.exclude_from_export = {p for p in api.store if p not in ("notes/b.md", "new/c.md")}
    api.enqueue(make_job("backup", {"mode": "incremental", "base_backup_id": "b1"}, job_id="b2"))
    assert run_worker(api) == EXIT_OK
    incr = api.completed[-1]
    return api, full, incr, state1


def _restore_config(api, full, incr, **extra):
    def archive(result):
        data = api.artifacts[result["archive_artifact"]]
        return {"id": result["archive_artifact"], "sha256": sha(data), "size": len(data)}

    return {
        "manifest_artifact": incr["manifest_artifact"],
        "manifest_sha256": incr["manifest_sha256"],
        "archives": [archive(full), archive(incr)],
        **extra,
    }


def test_restore_rebuilds_the_exact_vault_state_from_a_backup_chain(run_worker):
    api, full, incr, _ = _backup_chain(run_worker)
    target = FakeApi()
    target.artifacts = dict(api.artifacts)
    target.enqueue(make_job("restore", _restore_config(api, full, incr), job_id="r1"))
    assert run_worker(target) == EXIT_OK
    assert target.store == api.store  # state 2 incl. changed + new files, unchanged from base
    assert target.folders == api.folders
    [result] = target.completed
    assert (
        result["failed"] == 0 and result["restored_from_manifest_sha256"] == incr["manifest_sha256"]
    )
    assert target.artifacts[result["report_artifact"]]  # a restore report was published


def test_restore_of_an_older_backup_restores_the_older_state(run_worker):
    api, full, _incr, state1 = _backup_chain(run_worker)
    target = FakeApi()
    target.artifacts = dict(api.artifacts)
    config = {
        "manifest_artifact": full["manifest_artifact"],
        "manifest_sha256": full["manifest_sha256"],
        "archives": [
            {
                "id": full["archive_artifact"],
                "sha256": full["archive_sha256"],
                "size": full["archive_bytes"],
            }
        ],
    }
    target.enqueue(make_job("restore", config, job_id="r1"))
    assert run_worker(target) == EXIT_OK
    assert target.store == state1  # version-aware: exactly what the backup captured


def test_restore_refuses_an_existing_target_without_authorisation(run_worker):
    api, full, incr, _ = _backup_chain(run_worker)
    target = FakeApi()
    target.artifacts = dict(api.artifacts)
    target.store = {"precious.md": b"do not touch"}
    cfg = _restore_config(api, full, incr, target_exists=True)
    target.enqueue(make_job("restore", cfg, job_id="r1"))
    assert run_worker(target) == EXIT_JOB_FAILED
    assert target.store == {"precious.md": b"do not touch"} and not target.upload_count
    assert target.failed[0]["retryable"] is False


def test_restore_with_explicit_authorisation_still_follows_the_api_plan(run_worker):
    api, full, incr, _ = _backup_chain(run_worker)
    target = FakeApi()
    target.artifacts = dict(api.artifacts)
    target.store = {"notes/b.md": b"stale version"}
    target.allow_overwrite = True
    cfg = _restore_config(api, full, incr, target_exists=True, overwrite_authorized=True)
    target.enqueue(make_job("restore", cfg, job_id="r1"))
    assert run_worker(target) == EXIT_OK
    assert target.store == api.store


def test_restore_detects_an_incomplete_backup_chain(run_worker):
    api, full, incr, _ = _backup_chain(run_worker)
    target = FakeApi()
    target.artifacts = dict(api.artifacts)
    cfg = _restore_config(api, full, incr)
    cfg["archives"] = cfg["archives"][1:]  # base archive missing
    target.enqueue(make_job("restore", cfg, job_id="r1"))
    assert run_worker(target) == EXIT_JOB_FAILED
    assert not target.store and not target.completed
    assert target.failed[0]["retryable"] is False


def test_restore_rejects_artifacts_that_fail_their_checksum(run_worker):
    api, full, incr, _ = _backup_chain(run_worker)
    target = FakeApi()
    target.artifacts = dict(api.artifacts)
    target.artifacts[full["archive_artifact"]] += b"corruption"
    target.enqueue(make_job("restore", _restore_config(api, full, incr), job_id="r1"))
    assert run_worker(target) == EXIT_JOB_FAILED
    assert not target.store and target.failed[0]["retryable"] is True


def test_restore_config_validation(run_worker):
    target = FakeApi()
    target.enqueue(make_job("restore", {"archives": []}, job_id="r1"))
    run_worker(target)
    assert target.failed[0]["retryable"] is False


@pytest.mark.parametrize("change", ["deleted", "file_became_folder"])
def test_restore_drops_what_was_removed_after_the_base_backup(run_worker, change):
    api = seeded()
    api.enqueue(make_job("backup", {"mode": "full"}, job_id="b1"))
    assert run_worker(api) == EXIT_OK
    full = api.completed[-1]
    del api.store["notes/a.md"]
    if change == "file_became_folder":
        api.store["notes/a.md/inner.md"] = b"nested"
        api.folders.add("notes/a.md")
    api.exclude_from_export = {p for p in api.store if p != "notes/a.md/inner.md"}
    api.enqueue(make_job("backup", {"mode": "incremental", "base_backup_id": "b1"}, job_id="b2"))
    assert run_worker(api) == EXIT_OK
    target = FakeApi()
    target.artifacts = dict(api.artifacts)
    config = _restore_config(api, full, api.completed[-1])
    target.enqueue(make_job("restore", config, job_id="r1"))
    assert run_worker(target) == EXIT_OK
    assert target.store == api.store and target.folders == api.folders


def test_offline_verify_and_recover(run_worker, tmp_path, capsys, monkeypatch):
    monkeypatch.delenv("OFORODO_WORKER_TOKEN", raising=False)
    api, full, incr, _ = _backup_chain(run_worker)

    def save(name, key):
        (tmp_path / name).write_bytes(api.artifacts[key])
        return str(tmp_path / name)

    manifest = save("m.jsonl", incr["manifest_artifact"])
    chain = ["--manifest", manifest, "--manifest-sha256", incr["manifest_sha256"]]
    chain += ["--archive", save("full.zip", full["archive_artifact"])]
    chain += ["--archive", save("incr.zip", incr["archive_artifact"])]
    out = tmp_path / "recovered"
    assert main(["verify-backup", *chain]) == 0 and not out.exists()
    assert main(["recover", *chain, "--out", str(out)]) == 0
    got = {p.relative_to(out).as_posix(): p.read_bytes() for p in out.rglob("*") if p.is_file()}
    assert got == api.store
    assert main(["recover", *chain, "--out", str(out)]) == 1  # never overwrites
    (tmp_path / "full.zip").write_bytes(b"damaged")
    assert main(["recover", *chain, "--out", str(tmp_path / "other")]) == 1
    assert not (tmp_path / "other").exists() and not list(tmp_path.glob(".recover-*"))
    assert "backup check failed" in capsys.readouterr().err
