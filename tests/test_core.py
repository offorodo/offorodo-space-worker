from __future__ import annotations

import io
import json
import logging
import random
from datetime import UTC, datetime

import pytest

from conftest import TOKEN, make_settings
from offorodo_worker import redact
from offorodo_worker.checkpoint import CheckpointManager
from offorodo_worker.codespace import maybe_stop_codespace
from offorodo_worker.config import ArchiveLimits, Settings
from offorodo_worker.errors import (
    ConfigError,
    DeferJob,
    PermanentError,
    RateLimited,
    ResourceError,
    RetryableError,
)
from offorodo_worker.hashing import sha256_file, sha256_stream
from offorodo_worker.index import FileIndex
from offorodo_worker.manifest import read_manifest, write_manifest
from offorodo_worker.models import ManifestEntry
from offorodo_worker.progress import ProgressTracker
from offorodo_worker.resources import available_memory_bytes, require_disk, require_memory
from offorodo_worker.retry import RateGate, RetryPolicy, backoff_delay, retry_call

pytestmark = pytest.mark.unit


# -- hashing ----------------------------------------------------------
def test_sha256_known_vectors(tmp_path):
    assert (
        sha256_stream(io.BytesIO(b"abc"))[0]
        == "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    )
    empty = tmp_path / "e"
    empty.write_bytes(b"")
    assert sha256_file(empty) == (
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        0,
    )


def test_sha256_streaming_matches_across_chunk_sizes(tmp_path):
    data = bytes(range(256)) * 1000
    f = tmp_path / "f"
    f.write_bytes(data)
    reference = sha256_file(f)
    for chunk in (1, 7, 4096, 10**7):
        assert sha256_file(f, chunk) == reference
    assert reference[1] == len(data)


# -- index: duplicates and batching -----------------------------------
def _entry(path, data=None, kind="file"):
    import hashlib

    if kind == "folder":
        return ManifestEntry(path, "folder")
    return ManifestEntry(path, "file", len(data), hashlib.sha256(data).hexdigest())


def test_duplicate_detection_uses_content_not_names(tmp_path):
    idx = FileIndex(tmp_path / "i.sqlite")
    idx.add(_entry("a/readme.md", b"same"))
    idx.add(_entry("b/copy-of-readme.md", b"same"))  # identical content, different name
    idx.add(_entry("c/readme.md", b"different"))  # same name as a/readme.md, other content
    idx.add(_entry("e1.md", b""))
    idx.add(_entry("e2.md", b""))  # empty files are not reported as duplicates
    idx.commit()
    assert idx.mark_duplicates() == 1
    assert idx.duplicate_of("b/copy-of-readme.md") == "a/readme.md"
    assert idx.duplicate_of("a/readme.md") is None
    assert idx.duplicate_of("c/readme.md") is None
    assert idx.duplicate_of("e2.md") is None


def test_index_batches_by_count_and_bytes_and_streams_in_order(tmp_path):
    idx = FileIndex(tmp_path / "i.sqlite")
    for i in range(2500):
        idx.add(_entry(f"f{i:05d}.md", b"x" * 10))
    idx.commit()
    assert [e.path for e in idx.next_batch("", "pending", 3, 10**9)] == [
        "f00000.md",
        "f00001.md",
        "f00002.md",
    ]
    assert len(idx.next_batch("", "pending", 100, 35)) == 3  # byte budget caps the batch
    assert len(idx.next_batch("", "pending", 100, 1)) == 1  # always makes progress
    paths = [e.path for e in idx.iter_all()]  # crosses the 1000-row page boundary
    assert paths == sorted(paths) and len(paths) == 2500 == len(set(paths))
    assert idx.totals()["files"] == 2500


# -- manifest ---------------------------------------------------------
def test_manifest_is_deterministic_complete_and_verifiable(tmp_path):
    idx = FileIndex(tmp_path / "i.sqlite")
    idx.add(_entry("z.md", b"zz"))
    idx.add(_entry("d", kind="folder"))
    idx.add(_entry("d/copy.md", b"zz"))
    idx.add(_entry(".obsidian/app.json", b"{}"))
    idx.commit()
    idx.mark_duplicates()
    when = datetime(2026, 1, 1, tzinfo=UTC)
    a = write_manifest(idx, tmp_path / "m1.jsonl", job_id="j", kind="vault_import", now=when)
    b = write_manifest(idx, tmp_path / "m2.jsonl", job_id="j", kind="vault_import", now=when)
    assert a.sha256 == b.sha256 == sha256_file(tmp_path / "m1.jsonl")[0]
    assert (a.files, a.folders, a.bytes, a.duplicates) == (3, 1, 6, 1)
    lines = list(read_manifest(tmp_path / "m1.jsonl"))
    assert [x["path"] for x in lines] == [".obsidian/app.json", "d", "d/copy.md", "z.md"]
    assert next(x for x in lines if x["path"] == "z.md")["sha256"]
    assert next(x for x in lines if x["path"] == "z.md")["duplicate_of"] == "d/copy.md"
    header = json.loads((tmp_path / "m1.jsonl").read_text().splitlines()[0])
    assert header["generated_at"] == "2026-01-01T00:00:00Z" and header["files"] == 3


# -- checkpoints ------------------------------------------------------
def test_checkpoint_persists_locally_then_remotely(tmp_path):
    saved = []
    cp = CheckpointManager("job1", tmp_path / "cp.json", saved.append)
    cp.update(phase="upload", n=5)
    cp.commit()
    assert saved[-1]["phase"] == "upload" and saved[-1]["seq"] == 1
    again = CheckpointManager("job1", tmp_path / "cp.json")
    assert again.load(None)["n"] == 5  # survives a restart with no API checkpoint


def test_checkpoint_prefers_the_newest_and_ignores_foreign_or_corrupt(tmp_path):
    cp = CheckpointManager("job1", tmp_path / "cp.json")
    cp.update(src="local")
    cp.commit()
    cp.commit()  # local seq 2
    fresh = CheckpointManager("job1", tmp_path / "cp.json")
    remote_old = {"schema": 1, "job_id": "job1", "seq": 1, "src": "remote"}
    remote_new = {"schema": 1, "job_id": "job1", "seq": 9, "src": "remote"}
    assert fresh.load(remote_old)["src"] == "local"
    assert fresh.load(remote_new)["src"] == "remote"
    assert CheckpointManager("other", tmp_path / "cp.json").load(None)["seq"] == 0
    (tmp_path / "cp.json").write_text("{not json")
    assert CheckpointManager("job1", tmp_path / "cp.json").load(None)["seq"] == 0


def test_checkpoint_local_write_survives_remote_failure_and_is_atomic(tmp_path):
    def boom(_state):
        raise RetryableError("api down")

    cp = CheckpointManager("job1", tmp_path / "cp.json", boom)
    cp.update(x=1)
    with pytest.raises(RetryableError):
        cp.commit()
    assert json.loads((tmp_path / "cp.json").read_text())["x"] == 1
    assert not list(tmp_path.glob("*.tmp"))


def test_checkpoint_size_is_bounded(tmp_path):
    cp = CheckpointManager("job1", tmp_path / "cp.json")
    cp.update(blob="x" * 70_000)
    with pytest.raises(PermanentError, match="too large"):
        cp.commit()


# -- retry ------------------------------------------------------------
POLICY = RetryPolicy(
    max_attempts=4, base_delay=1, factor=2, max_delay=5, jitter=0, max_inline_wait=60
)


def test_backoff_is_exponential_and_capped():
    assert [backoff_delay(POLICY, n) for n in (1, 2, 3, 4, 5)] == [1, 2, 4, 5, 5]
    jittery = RetryPolicy(base_delay=1, max_delay=5, jitter=0.5)
    assert all(backoff_delay(jittery, 9, random.Random(1)) <= 5 for _ in range(20))


def test_retry_succeeds_after_transient_failures_and_gives_up_eventually():
    waits, calls = [], []

    def flaky():
        calls.append(1)
        if len(calls) < 3:
            raise RetryableError("net")
        return "ok"

    assert retry_call(flaky, policy=POLICY, wait=lambda s, r: waits.append(s)) == "ok"
    assert waits == [1, 2]
    calls.clear()
    with pytest.raises(RetryableError):
        retry_call(
            lambda: (_ for _ in ()).throw(RetryableError("x")),
            policy=POLICY,
            wait=lambda s, r: waits.append(s),
        )


def test_permanent_errors_are_never_retried():
    calls = []

    def bad():
        calls.append(1)
        raise PermanentError("no")

    with pytest.raises(PermanentError):
        retry_call(bad, policy=POLICY, wait=lambda s, r: None)
    assert calls == [1]


def test_rate_limit_honours_retry_after_exactly_and_defers_long_waits():
    waits = []
    state = {"n": 0}

    def limited():
        state["n"] += 1
        if state["n"] == 1:
            raise RateLimited("flood", retry_after=17)
        return "done"

    assert retry_call(limited, policy=POLICY, wait=lambda s, r: waits.append(s)) == "done"
    assert waits == [17]  # not capped to max_delay: the provider said 17s
    with pytest.raises(DeferJob) as info:
        retry_call(
            lambda: (_ for _ in ()).throw(RateLimited("flood", retry_after=7200)),
            policy=POLICY,
            wait=lambda s, r: waits.append(s),
        )
    assert info.value.retry_after == 7200


def test_rate_gate_makes_other_threads_wait():
    gate = RateGate()
    gate.block_for(10, now=100.0)
    assert gate.remaining(104.0) == 6.0 and gate.remaining(111.0) == 0.0
    waits = []
    retry_call(
        lambda: "x",
        policy=POLICY,
        wait=lambda s, r: waits.append((s, r)),
        gate=gate,
        clock=lambda: 105.0,
    )
    assert waits == [(5.0, "rate-limited")]


# -- progress ---------------------------------------------------------
def test_progress_never_fabricates_percent_or_eta():
    now = [0.0]
    t = ProgressTracker(clock=lambda: now[0])
    snap = t.snapshot()
    assert snap.percent is None and snap.eta_seconds is None
    t.set_totals(100, 1000)
    t.add(files_uploaded=10, bytes_processed=100)
    now[0] = 2.0  # too little data to extrapolate
    assert t.snapshot().percent == 10.0 and t.snapshot().eta_seconds is None
    now[0] = 10.0
    snap = t.snapshot()
    assert snap.eta_seconds == 90.0  # 900 bytes left at 10 bytes/s
    t.set_retry_state("rate-limited: waiting 30s")
    assert t.snapshot().eta_seconds is None  # no ETA while we are waiting
    t.set_retry_state(None)
    t.add(files_failed=2, files_skipped=3)
    snap = t.snapshot()
    assert (snap.completed_items, snap.failed_items, snap.files_processed) == (13, 2, 15)


def test_progress_resume_ignores_old_work_in_the_rate():
    now = [0.0]
    t = ProgressTracker(clock=lambda: now[0])
    t.restore(files_uploaded=50, bytes_processed=500)
    t.set_totals(100, 1000)
    assert t.snapshot().completed_items == 50 and t.snapshot().percent == 50.0
    now[0] = 10.0
    assert t.snapshot().eta_seconds is None  # nothing done in THIS session yet


# -- config / limits --------------------------------------------------
def test_job_limits_can_only_tighten():
    base = ArchiveLimits()
    tighter = base.tightened({"max_files": 10, "max_total_bytes": 123})
    assert (tighter.max_files, tighter.max_total_bytes) == (10, 123)
    assert base.tightened({"max_files": 10**9}).max_files == base.max_files
    with pytest.raises(ConfigError):
        base.tightened({"max_files": -1})
    with pytest.raises(ConfigError):
        base.tightened({"made_up": 1})
    with pytest.raises(ConfigError):
        base.tightened({"max_files": True})


@pytest.mark.parametrize(
    "url",
    ["http://api.example.com", "ftp://x", "https://", "not a url", "http://127.0.0.1.evil.com"],
)
def test_api_url_must_be_https(url):
    with pytest.raises(ConfigError):
        Settings.from_env({"OFORODO_API_URL": url, "OFORODO_WORKER_TOKEN": TOKEN})


def test_settings_from_env_and_localhost_http():
    s = Settings.from_env(
        {
            "OFORODO_API_URL": "http://localhost:8787/",
            "OFORODO_WORKER_TOKEN": TOKEN,
            "OFORODO_BATCH_FILES": "50",
            "CODESPACES": "true",
            "CODESPACE_NAME": "my-codespace",
        }
    )
    assert s.api_base_url == "http://localhost:8787" and s.batch_files == 50
    assert s.worker_id == "my-codespace" and s.stop_codespace_on_exit is True
    assert TOKEN not in repr(s) and TOKEN not in str(s)


def test_settings_require_credentials_and_validate_numbers():
    with pytest.raises(ConfigError, match="OFORODO_WORKER_TOKEN"):
        Settings.from_env({"OFORODO_API_URL": "https://a.example"})
    with pytest.raises(ConfigError, match="number"):
        Settings.from_env(
            {
                "OFORODO_API_URL": "https://a.example",
                "OFORODO_WORKER_TOKEN": TOKEN,
                "OFORODO_BATCH_FILES": "lots",
            }
        )


# -- redaction --------------------------------------------------------
def test_redaction_scrubs_registered_secrets_and_patterns():
    redact.register_secret("s3cr3t-value-123")
    text = "oops s3cr3t-value-123 and Authorization: Bearer abcdefghijkl and API_TOKEN=xyz123456"
    out = redact.redact(text)
    assert "s3cr3t-value-123" not in out and "abcdefghijkl" not in out and "xyz123456" not in out


def test_logging_filter_redacts_messages_and_tracebacks():
    redact.register_secret(TOKEN)
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    redact.install_redaction(handler)
    logger = logging.getLogger("redact-test")
    logger.propagate = False
    logger.addHandler(handler)
    try:
        raise RuntimeError(f"failure with {TOKEN}")
    except RuntimeError:
        logger.exception("token is %s", TOKEN)
    assert TOKEN not in stream.getvalue() and "REDACTED" in stream.getvalue()


# -- resources --------------------------------------------------------
def test_resource_checks(tmp_path):
    require_disk(tmp_path, 1, 0)
    with pytest.raises(ResourceError):
        require_disk(tmp_path, 10**18, 0)
    mem = tmp_path / "meminfo"
    mem.write_text("MemTotal: 100 kB\nMemAvailable: 2048 kB\n")
    assert available_memory_bytes(str(mem)) == 2048 * 1024
    assert available_memory_bytes(str(tmp_path / "missing")) is None
    require_memory(0)


# -- codespace stop ---------------------------------------------------
class _Result:
    def __init__(self, code):
        self.returncode = code


def test_codespace_stop_uses_fixed_argv_and_only_when_enabled(tmp_path):
    on = make_settings(tmp_path, stop_codespace_on_exit=True)
    off = make_settings(tmp_path, stop_codespace_on_exit=False)
    calls = []

    def run(argv, **kw):
        calls.append(argv)
        return _Result(0)

    env = {"CODESPACE_NAME": "my-space-123"}
    assert maybe_stop_codespace(off, 0, env, run, lambda _n: "/usr/bin/gh") is False
    assert maybe_stop_codespace(on, 2, env, run, lambda _n: "/usr/bin/gh") is False  # config error
    assert maybe_stop_codespace(on, 0, {}, run, lambda _n: "/usr/bin/gh") is False
    assert (
        maybe_stop_codespace(on, 0, {"CODESPACE_NAME": "x; rm -rf /"}, run, lambda _n: "gh")
        is False
    )
    assert maybe_stop_codespace(on, 0, env, run, lambda _n: None) is False
    assert not calls
    assert maybe_stop_codespace(on, 0, env, run, lambda _n: "/usr/bin/gh") is True
    assert calls == [["gh", "codespace", "stop", "-c", "my-space-123"]]
    assert maybe_stop_codespace(on, 0, env, lambda a, **k: _Result(1), lambda _n: "gh") is False
