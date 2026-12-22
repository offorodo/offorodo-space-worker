"""Data shapes shared by the API client, handlers and runner."""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any


class JobKind(StrEnum):
    VAULT_IMPORT = "vault_import"
    VAULT_EXPORT = "vault_export"
    BACKUP = "backup"
    RESTORE = "restore"
    REINDEX = "reindex"


class JobStatus(StrEnum):
    AWAITING_INPUT = "awaiting_input"
    QUEUED = "queued"
    RUNNING = "running"
    PAUSED = "paused"
    CANCELLING = "cancelling"
    CANCELLED = "cancelled"
    SUCCEEDED = "succeeded"
    FAILED = "failed"


@dataclass
class Lease:
    token: str
    duration: float  # seconds granted by the API
    issued_at: float = field(default_factory=time.monotonic)  # local monotonic: immune to skew

    def remaining(self, now: float | None = None) -> float:
        now = time.monotonic() if now is None else now
        return self.duration - (now - self.issued_at)


@dataclass
class Job:
    id: str
    kind: str
    config: dict[str, Any]
    checkpoint: dict[str, Any]
    lease: Lease
    retry_count: int = 0


@dataclass(frozen=True)
class ManifestEntry:
    path: str
    kind: str  # "file" | "folder"
    size: int = 0
    sha256: str | None = None
    file_ref: str | None = None  # opaque API reference (export/backup only)
    include: bool = True  # backups: False = unchanged since base, not stored in this archive
    version: int | None = None
    mtime: float | None = None  # unix seconds, only if the API supplies it


@dataclass(frozen=True)
class PlanDecision:
    action: str  # "upload" | "skip_unchanged" | "skip_duplicate" | "conflict"
    reason: str = ""


@dataclass(frozen=True)
class StoredFile:
    path: str
    size: int
    sha256: str | None
    file_ref: str | None = None


@dataclass(frozen=True)
class VerifyResult:
    ok: bool
    size: int | None = None
    sha256: str | None = None
    message: str = ""


@dataclass(frozen=True)
class SourceInfo:
    size: int
    sha256: str


@dataclass(frozen=True)
class ArtifactRef:
    id: str
    size: int | None = None
    sha256: str | None = None


@dataclass(frozen=True)
class Verdict:
    accepted: bool
    reason: str = ""


@dataclass(frozen=True)
class ProgressAck:
    cancel_requested: bool = False


@dataclass
class Progress:
    phase: str = "starting"
    current_operation: str = ""
    total_items: int | None = None
    completed_items: int = 0
    failed_items: int = 0
    files_discovered: int = 0
    files_processed: int = 0
    files_uploaded: int = 0
    files_skipped: int = 0
    files_failed: int = 0
    bytes_processed: int = 0
    bytes_uploaded: int = 0
    percent: float | None = None
    eta_seconds: float | None = None
    retry_state: str | None = None

    def as_dict(self) -> dict[str, Any]:
        return dict(self.__dict__)
