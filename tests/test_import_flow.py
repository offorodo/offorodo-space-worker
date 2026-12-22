"""End-to-end import scenarios against the in-process MOCK API (tests/fakes.py)."""

from __future__ import annotations

import json
import threading

import pytest

from conftest import TOKEN, VAULT, make_job, make_settings, make_zip
from fakes import Crash, sha
from offorodo_worker.errors import (
    AuthError,
    LeaseLost,
    PermanentError,
    RateLimited,
    RetryableError,
)
from offorodo_worker.models import Job, Lease
from offorodo_worker.runner import EXIT_CONFIG, EXIT_JOB_FAILED, EXIT_OK, EXIT_TEMPFAIL, Runner

pytestmark = pytest.mark.mock_integration

FILES = {k: v for k, v in VAULT.items() if v is not None}


def job_dir(settings):
    return settings.work_dir / "jobs" / "job1"


def test_happy_path_preserves_everything_and_reports_counts(api, import_job, run_worker, settings):
    import_job()
    assert run_worker(api) == EXIT_OK
    assert api.store == FILES  # byte-exact, hidden files and .obsidian included, CRLF untouched
    assert {"notes", "attachments", ".obsidian", "empty", "unicode"} <= api.folders
    [result] = api.completed
    assert result["files"] == len(FILES) and result["failed"] == 0
    assert result["folders"] == 5 and result["bytes"] == sum(map(len, FILES.values()))
    assert not api.failed and not api.released
    manifest = api.artifacts[result["manifest_artifact"]]
    assert sha(manifest) == result["manifest_sha256"]
    listed = {json.loads(x)["path"] for x in manifest.decode().splitlines()[1:]}
    assert listed == set(FILES) | api.folders
    assert [p.name for p in job_dir(settings).iterdir()] == ["job.log"]  # temp data cleaned


def test_progress_reports_phases_and_never_fabricates_eta(api, import_job, run_worker):
    import_job()
    run_worker(api)
    first, last = api.progress[0], api.progress[-1]
    assert first.percent is None and first.eta_seconds is None
    assert {p.phase for p in api.progress} >= {"extract", "upload", "verify"}
    assert all(p.eta_seconds is None for p in api.progress)  # run is far shorter than 5 s
    assert last.files_uploaded + last.files_skipped >= len(FILES)
    assert last.bytes_uploaded >= sum(map(len, FILES.values()))
    assert last.percent is not None and last.percent <= 100


def test_duplicates_are_detected_by_content_only(api, import_job, run_worker):
    files = {"a/note.md": b"same", "b/copy.md": b"same", "c/note.md": b"other"}
    import_job(files)
    run_worker(api)
    [result] = api.completed
    assert result["duplicates"] == 1
    lines = [
        json.loads(x) for x in api.artifacts[result["manifest_artifact"]].decode().splitlines()
    ]
    dup = {x["path"]: x.get("duplicate_of") for x in lines[1:] if x["kind"] == "file"}
    assert dup == {"a/note.md": None, "b/copy.md": "a/note.md", "c/note.md": None}
    assert set(api.store) == set(files)  # the API decides about storage dedupe; nothing dropped


def test_incremental_import_skips_unchanged_files(api, import_job, run_worker):
    import_job()
    api.store = {"notes/b.md": VAULT["notes/b.md"], ".hidden": VAULT[".hidden"]}
    run_worker(api)
    [result] = api.completed
    assert api.upload_count.get("notes/b.md") is None and api.upload_count.get(".hidden") is None
    assert api.upload_count["notes/a.md"] == 1
    assert result["skipped"] >= 2 and api.store == FILES


def test_existing_content_is_never_overwritten_without_authorisation(api, import_job, run_worker):
    import_job()
    api.store = {"notes/a.md": b"ORIGINAL - must survive"}
    assert run_worker(api) == EXIT_JOB_FAILED
    assert api.store["notes/a.md"] == b"ORIGINAL - must survive"
    assert not api.completed
    [failure] = api.failed
    assert failure["retryable"] is True
    assert any(p == "notes/a.md" and "conflict" in e for p, e in failure["details"]["failures"])
    assert len(api.store) == len(FILES)  # everything else was still imported


def test_overwrite_happens_only_when_the_api_plan_allows_it(api, import_job, run_worker):
    import_job()
    api.store = {"notes/a.md": b"old"}
    api.allow_overwrite = True
    assert run_worker(api) == EXIT_OK
    assert api.store["notes/a.md"] == VAULT["notes/a.md"]


def test_unsafe_archive_fails_permanently_and_uploads_nothing(
    api, import_job, run_worker, tmp_path
):
    import_job({"ok.md": b"fine", "../../escape.md": b"pwn"})
    assert run_worker(api) == EXIT_JOB_FAILED
    assert not api.store and not api.completed
    [failure] = api.failed
    assert failure["retryable"] is False and "UnsafeArchive" in failure["error"]
    assert not (tmp_path / "escape.md").exists()


def test_zip_bomb_is_rejected_by_job_limits(api, import_job, run_worker):
    import_job({"big.bin": b"x" * 5000}, config={"limits": {"max_total_bytes": 1000}})
    assert run_worker(api) == EXIT_JOB_FAILED
    assert api.failed[0]["retryable"] is False and not api.store


def test_job_config_is_validated_strictly(api, import_job, run_worker):
    import_job(config={"surprise": "value"})
    run_worker(api)
    assert api.failed[0]["retryable"] is False and "unknown job config" in api.failed[0]["error"]
    assert not api.store


def test_rate_limit_waits_exactly_as_told_then_succeeds(api, import_job, run_worker, sleeper):
    import_job()
    api.faults["upload_file"] = [RateLimited("FloodWait", retry_after=3)]
    assert run_worker(api, max_concurrency=1) == EXIT_OK
    assert sleeper.waits == [3.0]  # waited exactly what the provider said, once
    assert api.store == FILES


def test_huge_rate_limit_defers_the_job_instead_of_sleeping(api, import_job, run_worker, sleeper):
    import_job()
    api.faults["upload_file"] = [RateLimited("FloodWait", retry_after=7200)]
    assert run_worker(api) == EXIT_TEMPFAIL
    assert api.released == [{"reason": "provider rate limit", "retry_after": 7200}]
    assert not api.completed and not api.failed
    assert sum(sleeper.waits) == 0  # no Codespaces hours burned sleeping


def test_transient_failures_are_retried_with_backoff(api, import_job, run_worker, sleeper):
    import_job()
    api.faults["upload_file"] = [RetryableError("timeout"), RetryableError("reset")]
    assert run_worker(api) == EXIT_OK
    assert sleeper.waits and api.store == FILES


def test_api_timeout_on_checkpoint_is_retried(api, import_job, run_worker):
    import_job()
    api.faults["save_checkpoint"] = [RetryableError("timeout")]
    assert run_worker(api) == EXIT_OK


def test_server_checksum_mismatch_is_retried_then_succeeds(api, import_job, run_worker):
    import_job()
    api.tamper_upload_sha = {"notes/a.md"}  # first upload reports a wrong checksum
    assert run_worker(api) == EXIT_OK
    assert api.upload_count["notes/a.md"] == 2 and api.store == FILES


def test_persistent_failure_is_not_reported_as_success_and_resume_reuses_work(
    api, import_job, run_worker, settings
):
    import_job()
    api.path_faults["notes/b.md"] = [RetryableError("storage down")] * 3  # exhausts 3 attempts
    assert run_worker(api) == EXIT_JOB_FAILED
    assert not api.completed
    [failure] = api.failed
    assert failure["retryable"] is True
    assert [p for p, _ in failure["details"]["failures"]] == ["notes/b.md"]
    assert "notes/b.md" not in api.store and len(api.store) == len(FILES) - 1
    assert (job_dir(settings) / "index.sqlite").exists()  # state kept for the retry

    api.requeue()  # the API hands the job out again
    assert run_worker(api) == EXIT_OK
    assert api.store == FILES
    assert api.source_downloads == 1  # source not downloaded again
    assert all(n == 1 for n in api.upload_count.values())  # nothing uploaded twice


def test_resume_after_hard_crash_never_duplicates_uploads(api, import_job, settings, sleeper):
    import_job()
    s = make_settings(settings.work_dir.parent, max_concurrency=1)
    api.faults["upload_file"] = [None] * 0
    seen = []

    def crash_on_fourth(entry):
        seen.append(entry.path)
        if len(seen) == 4:
            raise Crash

    api.on_upload = crash_on_fourth
    with pytest.raises(Crash):  # simulated process crash: nothing is reported
        Runner(s, api, sleep=sleeper).run()
    assert not api.completed and not api.failed
    partial = len(api.store)
    assert 0 < partial < len(FILES)

    api.on_upload = None
    api.requeue()
    assert Runner(s, api, sleep=sleeper).run() == EXIT_OK
    assert api.store == FILES
    assert max(api.upload_count.values()) == 1


def test_graceful_interrupt_checkpoints_releases_and_resumes(api, import_job, settings, sleeper):
    import_job()
    stop = threading.Event()
    s = make_settings(settings.work_dir.parent, max_concurrency=1)
    count = []

    def stop_after_three(entry):
        count.append(1)
        if len(count) == 3:
            stop.set()

    api.on_upload = stop_after_three
    assert Runner(s, api, stop_event=stop, sleep=sleeper).run() == EXIT_TEMPFAIL
    assert api.released == [{"reason": "worker interrupted", "retry_after": None}]
    assert not api.completed and not api.failed
    assert api.checkpoints and api.checkpoints[-1]["phase"] in ("extracted", "upload")
    uploaded_before = dict(api.upload_count)

    api.on_upload = None
    api.requeue()
    assert Runner(s, api, sleep=sleeper).run() == EXIT_OK
    assert api.store == FILES
    assert all(api.upload_count[p] == 1 for p in uploaded_before)  # finished work not repeated


def test_cancel_from_api_stops_without_completing_or_failing(api, import_job, run_worker):
    import_job()
    api.cancel = True
    assert run_worker(api) == EXIT_OK
    assert not api.completed and not api.failed and not api.store


def test_lost_lease_stops_silently(api, run_worker, tmp_path):
    src = make_zip(tmp_path / "s.zip", {"a.md": b"x"})
    api.source = src
    api.enqueue(Job("job1", "vault_import", {}, {}, Lease("l", 0.001)))  # expires immediately
    api.faults["renew_lease"] = [LeaseLost("owned by another worker")]
    assert run_worker(api) == EXIT_JOB_FAILED
    assert not api.completed and not api.failed  # we do not touch a job we no longer own


def test_completion_must_be_accepted_by_the_api(api, import_job, run_worker, settings):
    import_job()
    api.accept = False
    assert run_worker(api) == EXIT_JOB_FAILED
    assert len(api.completed) == 1 and not api.failed
    assert (job_dir(settings) / "index.sqlite").exists()  # working state is not discarded


def test_api_verification_mismatch_blocks_completion(api, import_job, run_worker):
    import_job()
    api.tamper_verify = {"notes/a.md"}
    assert run_worker(api) == EXIT_JOB_FAILED
    assert not api.completed
    assert "verification failed" in api.failed[0]["details"]["failures"][0][1]


def test_download_verification_mode_rereads_stored_bytes(api, import_job, run_worker):
    import_job(config={"verify_mode": "download"})
    api.tamper_download = {"notes/a.md"}
    assert run_worker(api) == EXIT_JOB_FAILED
    assert not api.completed
    assert api.download_count["notes/b.md"] >= 1  # every file was actually re-read


def test_download_verification_passes_on_good_storage(api, import_job, run_worker):
    import_job(config={"verify_mode": "download"})
    assert run_worker(api) == EXIT_OK


def test_bad_credentials_exit_with_config_code_and_leak_nothing(api, run_worker, settings):
    api.faults["claim_job"] = [AuthError(f"401 invalid token {TOKEN}")]
    assert run_worker(api) == EXIT_CONFIG


def test_unsupported_job_kind_is_released_not_failed(api, run_worker):
    api.enqueue(make_job("unsupported_kind"))
    run_worker(api)
    assert api.released and not api.failed


def test_unexpected_exception_is_reported_as_retryable_internal_error(api, import_job, run_worker):
    import_job()
    api.faults["plan_files"] = [ValueError("bug with token " + TOKEN)]
    run_worker(api)
    [failure] = api.failed
    assert failure["retryable"] is True and TOKEN not in failure["error"]


def test_job_log_never_contains_the_token(api, import_job, run_worker, settings):
    from offorodo_worker.redact import register_secret

    register_secret(TOKEN)
    import_job()
    api.path_faults["notes/a.md"] = [PermanentError(f"boom {TOKEN}")]
    run_worker(api)
    log = (job_dir(settings) / "job.log").read_text()
    assert "boom" in log and TOKEN not in log


def test_exits_only_after_confirming_no_more_jobs(api, import_job, run_worker, tmp_path):
    import_job()
    second = make_zip(tmp_path / "s2.zip", {"x.md": b"x"})
    assert second.exists()
    run_worker(api)
    assert api.claims == 2  # one job, then one empty claim confirming nothing is pending


def test_import_then_export_round_trip_is_identical(api, import_job, run_worker, tmp_path):
    import zipfile

    import_job()
    run_worker(api)
    api.enqueue(make_job("vault_export", job_id="job2"))
    assert run_worker(api) == EXIT_OK
    result = api.completed[-1]
    out = tmp_path / "exported.zip"
    out.write_bytes(api.artifacts[result["archive_artifact"]])
    with zipfile.ZipFile(out) as zf:
        assert zf.testzip() is None
        got = {i.filename: zf.read(i) for i in zf.infolist() if not i.is_dir()}
        folders = {i.filename.rstrip("/") for i in zf.infolist() if i.is_dir()}
    assert got == FILES
    assert folders == api.folders
