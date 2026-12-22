"""Exception taxonomy. The runner decides what to report based on these types."""

from __future__ import annotations


class WorkerError(Exception):
    """Base class for all worker errors."""


class RetryableError(WorkerError):
    """A transient failure (network, 5xx, timeout, partial upload, temp storage)."""


class RateLimited(RetryableError):  # noqa: N818 - reads better than RateLimitedError
    """Provider or API asked us to slow down (HTTP 429, Telegram FloodWait)."""

    def __init__(self, message: str = "rate limited", retry_after: float | None = None):
        super().__init__(message)
        self.retry_after = retry_after


class IntegrityError(RetryableError):
    """Bytes or checksums did not match what was expected. Retried a bounded number of times."""


class PermanentError(WorkerError):
    """Retrying cannot help (bad payload, unsafe archive, authorization failure)."""


class VerificationFailed(PermanentError):  # noqa: N818
    """The API checked the result and rejected it."""


class AuthError(PermanentError):
    """The API rejected the worker credential."""


class ConfigError(PermanentError):
    """Invalid worker settings or job configuration."""


class ResourceError(PermanentError):
    """Not enough disk or memory on this machine for the job."""


class ArchiveError(PermanentError):
    """The archive cannot be processed."""


class UnsafeArchive(ArchiveError):  # noqa: N818
    """The archive violates a safety rule (traversal, symlink, bomb, ...)."""


class CorruptArchive(ArchiveError):  # noqa: N818
    """The archive is damaged or does not match its declared checksums."""


class LeaseLost(PermanentError):  # noqa: N818
    """Another worker owns the job now (or our lease expired). Stop immediately, report nothing."""


class JobCancelled(WorkerError):  # noqa: N818
    """The API asked us to stop this job."""


class Interrupted(WorkerError):  # noqa: N818
    """Local shutdown signal received; state was checkpointed at a safe point."""


class IncompleteJob(WorkerError):
    """Some items failed after retries. The job must NOT be reported as completed."""

    def __init__(self, message: str, details: dict | None = None):
        super().__init__(message)
        self.details = details or {}


class DeferJob(WorkerError):  # noqa: N818
    """Give the job back and ask the API to retry after `retry_after` seconds.

    Used instead of sleeping for a long provider wait, which would burn Codespaces quota.
    """

    def __init__(self, retry_after: float, reason: str = "deferred"):
        super().__init__(f"{reason} (retry after {retry_after:.0f}s)")
        self.retry_after = retry_after
        self.reason = reason
