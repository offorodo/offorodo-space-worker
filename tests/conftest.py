from __future__ import annotations

import logging
import threading
import zipfile
from pathlib import Path

import pytest

from fakes import FakeApi
from offorodo_worker import redact
from offorodo_worker.config import Settings
from offorodo_worker.models import Job, Lease
from offorodo_worker.retry import RetryPolicy
from offorodo_worker.runner import Runner

TOKEN = "tok-test-0123456789abcdef"


@pytest.fixture(autouse=True)
def _clean_secrets():
    redact.clear_secrets()
    yield
    redact.clear_secrets()


def make_settings(tmp_path: Path, **over) -> Settings:
    base = {
        "api_base_url": "https://api.example.test",
        "worker_token": TOKEN,
        "worker_id": "test-worker",
        "work_dir": tmp_path / "work",
        "batch_files": 3,
        "batch_bytes": 1 << 20,
        "max_concurrency": 2,
        "progress_interval": 0.0,
        "min_free_disk_bytes": 0,
        "min_free_memory_bytes": 0,
        "retry": RetryPolicy(
            max_attempts=3, base_delay=0.01, max_delay=0.05, jitter=0.0, max_inline_wait=60.0
        ),
    }
    base.update(over)
    return Settings(**base)


class Sleeper:
    """Records waits instead of sleeping."""

    def __init__(self) -> None:
        self.waits: list[float] = []
        self.now = 1000.0

    def clock(self) -> float:
        return self.now

    def __call__(self, seconds: float) -> None:
        self.waits.append(seconds)
        self.now += seconds  # fake time passes only when the worker "sleeps"


def make_job(kind: str, config: dict | None = None, job_id: str = "job1", **kw) -> Job:
    return Job(job_id, kind, config or {}, kw.pop("checkpoint", {}), Lease("lease-0", 600))


def make_zip(path: Path, files: dict[str, bytes | None]) -> Path:
    """files: name -> bytes (a file) or None (an explicit directory entry)."""
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as zf:
        for name, data in files.items():
            if data is None:
                zf.writestr(name if name.endswith("/") else name + "/", b"")
            else:
                zf.writestr(name, data)
    return path


VAULT = {
    "notes/a.md": b"# A\r\nline with CRLF\r\n",
    "notes/b.md": b"# B\n",
    ".obsidian/app.json": b'{"theme":"dark"}',
    ".hidden": b"secret config",
    "attachments/img.png": bytes(range(256)) * 3,
    "unicode/caf\u00e9 \u30ce\u30fc\u30c8.md": "caf\u00e9".encode(),
    "empty/": None,
}


@pytest.fixture
def settings(tmp_path):
    return make_settings(tmp_path)


@pytest.fixture
def api():
    return FakeApi()


@pytest.fixture
def sleeper():
    return Sleeper()


@pytest.fixture
def run_worker(settings, sleeper):
    """run_worker(api, **settings_overrides) -> exit code."""

    def go(api: FakeApi, stop: threading.Event | None = None, **over) -> int:
        s = make_settings(settings.work_dir.parent, **over) if over else settings
        return Runner(s, api, stop_event=stop, sleep=sleeper, clock=sleeper.clock).run()

    return go


@pytest.fixture
def import_job(api, tmp_path):
    def make(files=None, config=None, **kw):
        src = make_zip(tmp_path / "source.zip", files if files is not None else VAULT)
        api.source = src
        api.enqueue(make_job("vault_import", config, **kw))
        return src

    return make


@pytest.fixture(autouse=True)
def _quiet_logs():
    logging.getLogger("offorodo_worker").setLevel(logging.DEBUG)
