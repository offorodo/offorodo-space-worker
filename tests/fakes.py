"""In-process MOCK of the Offorodo API and its storage. Nothing here talks to a real service.

Fault injection: `api.faults[method]` is a list of exceptions raised once each, in order;
`api.path_faults[path]` does the same for upload_file/iter_file on one path.
"""

from __future__ import annotations

import hashlib
import threading
from collections import defaultdict
from pathlib import Path
from typing import Any

from offorodo_worker.api import ApiClient
from offorodo_worker.models import (
    ArtifactRef,
    Job,
    Lease,
    ManifestEntry,
    PlanDecision,
    Progress,
    ProgressAck,
    SourceInfo,
    StoredFile,
    Verdict,
    VerifyResult,
)


class Crash(BaseException):  # noqa: N818 - simulates a hard process crash (not an Exception)
    pass


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class FakeApi(ApiClient):
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.queue: list[Job] = []
        self.store: dict[str, bytes] = {}  # file path -> bytes
        self.folders: set[str] = set()
        self.artifacts: dict[str, bytes] = {}
        self.source: Path | None = None
        self.faults: dict[str, list[BaseException]] = defaultdict(list)
        self.path_faults: dict[str, list[BaseException]] = defaultdict(list)
        self.allow_overwrite = False
        self.accept = True
        self.cancel = False
        self.on_upload = None
        self.exclude_from_export: set[str] = set()  # include=False in export listings
        # tampering switches
        self.tamper_upload_sha: set[str] = set()
        self.tamper_verify: set[str] = set()
        self.tamper_download: set[str] = set()
        self.tamper_artifact_sha = False
        # recordings
        self.calls: list[str] = []
        self.upload_count: dict[str, int] = defaultdict(int)
        self.download_count: dict[str, int] = defaultdict(int)
        self.source_downloads = 0
        self.completed: list[dict[str, Any]] = []
        self.failed: list[dict[str, Any]] = []
        self.released: list[dict[str, Any]] = []
        self.checkpoints: list[dict[str, Any]] = []
        self.progress: list[Progress] = []
        self.claims = 0
        self.last_job: Job | None = None

    # -- helpers ----------------------------------------------------------------------------
    def enqueue(self, job: Job) -> None:
        self.queue.append(job)

    def requeue(self) -> None:
        """Hand the last job back, as the API does after a failure/release (fresh lease)."""
        job = self.last_job
        assert job is not None
        job.lease = Lease("lease-" + str(self.claims), 600)
        if self.checkpoints:
            job.checkpoint = dict(self.checkpoints[-1])
        self.queue.append(job)

    def _fault(self, name: str) -> None:
        with self.lock:
            queue = self.faults.get(name)
            exc = queue.pop(0) if queue else None
        if exc:
            raise exc

    def _path_fault(self, path: str) -> None:
        with self.lock:
            queue = self.path_faults.get(path)
            exc = queue.pop(0) if queue else None
        if exc:
            raise exc

    # -- ApiClient ----------------------------------------------------------------------------
    def claim_job(self, kinds):
        self._fault("claim_job")
        self.calls.append("claim_job")
        self.claims += 1
        for i, job in enumerate(self.queue):
            if job.kind in kinds or job.kind == "unsupported_kind":
                self.last_job = self.queue.pop(i)
                return self.last_job
        return None

    def renew_lease(self, job):
        self._fault("renew_lease")
        return Lease(job.lease.token, job.lease.duration)

    def report_progress(self, job, progress):
        self._fault("report_progress")
        self.progress.append(progress)
        return ProgressAck(self.cancel)

    def save_checkpoint(self, job, checkpoint):
        self._fault("save_checkpoint")
        self.checkpoints.append(checkpoint)

    def source_info(self, job):
        assert self.source is not None
        data = self.source.read_bytes()
        return SourceInfo(len(data), sha(data))

    def download_source(self, job, dest):
        self._fault("download_source")
        self.source_downloads += 1
        dest.write_bytes(self.source.read_bytes())

    def plan_files(self, job, entries):
        self._fault("plan_files")
        out = {}
        for e in entries:
            if e.kind == "folder":
                out[e.path] = PlanDecision("skip_unchanged" if e.path in self.folders else "upload")
            elif e.path in self.store:
                if sha(self.store[e.path]) == e.sha256:
                    out[e.path] = PlanDecision("skip_unchanged")
                elif self.allow_overwrite:
                    out[e.path] = PlanDecision("upload")
                else:
                    out[e.path] = PlanDecision("conflict", "exists with different content")
            else:
                out[e.path] = PlanDecision("upload")
        return out

    def upload_file(self, job, entry, path):
        if self.on_upload:
            self.on_upload(entry)
        self._fault("upload_file")
        self._path_fault(entry.path)
        if entry.kind == "folder":
            with self.lock:
                self.folders.add(entry.path)
            return StoredFile(entry.path, 0, None, entry.path)
        data = Path(path).read_bytes()
        digest = sha(data)
        if entry.path in self.tamper_upload_sha:
            self.tamper_upload_sha.discard(entry.path)
            digest = "0" * 64
        with self.lock:
            self.store[entry.path] = data
            self.upload_count[entry.path] += 1
        return StoredFile(entry.path, len(data), digest, entry.path)

    def verify_files(self, job, paths):
        self._fault("verify_files")
        out = {}
        for p in paths:
            if p in self.folders and p not in self.store:
                out[p] = VerifyResult(True)
            elif p in self.store:
                digest = "f" * 64 if p in self.tamper_verify else sha(self.store[p])
                out[p] = VerifyResult(True, len(self.store[p]), digest)
            else:
                out[p] = VerifyResult(False, message="not found")
        return out

    def iter_file(self, job, file_ref):
        self._fault("iter_file")
        self._path_fault(file_ref)
        with self.lock:
            self.download_count[file_ref] += 1
        data = self.store[file_ref]
        if file_ref in self.tamper_download:
            data = b"X" + data[1:] if data else b"X"
        for i in range(0, len(data), 16):
            yield data[i : i + 16]

    def list_export_entries(self, job, cursor):
        self._fault("list_export_entries")
        entries = [ManifestEntry(f, "folder") for f in sorted(self.folders)]
        for path, data in sorted(self.store.items()):
            entries.append(
                ManifestEntry(
                    path,
                    "file",
                    len(data),
                    sha(data),
                    file_ref=path,
                    include=path not in self.exclude_from_export,
                    version=1,
                )
            )
        entries.sort(key=lambda e: e.path)
        start = int(cursor or 0)
        page = entries[start : start + 2]
        nxt = start + 2
        return page, (str(nxt) if nxt < len(entries) else None)

    def upload_artifact(self, job, role, path, sha256, name):
        self._fault("upload_artifact")
        data = Path(path).read_bytes()
        artifact_id = f"{role}-{len(self.artifacts) + 1}"
        self.artifacts[artifact_id] = data
        digest = "0" * 64 if self.tamper_artifact_sha else sha(data)
        return ArtifactRef(artifact_id, len(data), digest)

    def download_artifact(self, job, artifact_id, dest):
        self._fault("download_artifact")
        dest.write_bytes(self.artifacts[artifact_id])

    def complete_job(self, job, result):
        self._fault("complete_job")
        self.completed.append(result)
        return Verdict(self.accept, "" if self.accept else "mismatch")

    def fail_job(self, job, error, *, retryable, details=None):
        self.failed.append({"error": error, "retryable": retryable, "details": details or {}})

    def release_job(self, job, reason, retry_after=None):
        self.released.append({"reason": reason, "retry_after": retry_after})
