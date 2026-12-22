"""Worker settings, loaded from the environment. Secrets are never included in repr()."""

from __future__ import annotations

import os
import socket
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from pathlib import Path
from urllib.parse import urlparse

from .errors import ConfigError
from .redact import register_secret
from .retry import RetryPolicy

MiB = 1024 * 1024
GiB = 1024 * MiB
LOCAL_HOSTS = {"localhost", "127.0.0.1", "::1"}


@dataclass(frozen=True)
class ArchiveLimits:
    """Hard safety limits for untrusted archives. Jobs may tighten them, never loosen them."""

    max_total_bytes: int = 10 * GiB
    max_files: int = 500_000
    max_file_bytes: int = 2 * GiB
    max_ratio: float = 200.0  # total uncompressed / archive size
    max_path_bytes: int = 1024
    max_component_bytes: int = 255
    max_depth: int = 64

    def tightened(self, overrides: Mapping[str, object] | None) -> ArchiveLimits:
        """Apply per-job limits, ignoring any value that would be looser than ours."""
        if not overrides:
            return self
        changes: dict[str, object] = {}
        for name in self.__dataclass_fields__:
            if name not in overrides:
                continue
            value = overrides[name]
            if isinstance(value, bool) or not isinstance(value, int | float) or value <= 0:
                raise ConfigError(f"limits.{name} must be a positive number")
            if value < getattr(self, name):
                changes[name] = type(getattr(self, name))(value)
        unknown = set(overrides) - set(self.__dataclass_fields__)
        if unknown:
            raise ConfigError(f"unknown limit(s): {', '.join(sorted(unknown))}")
        return replace(self, **changes)  # type: ignore[arg-type]


@dataclass(frozen=True)
class Settings:
    api_base_url: str
    worker_token: str = field(repr=False)
    worker_id: str
    work_dir: Path
    batch_files: int = 200
    batch_bytes: int = 64 * MiB
    max_concurrency: int = 2
    progress_interval: float = 10.0
    max_jobs_per_run: int | None = None
    min_free_disk_bytes: int = 512 * MiB
    min_free_memory_bytes: int = 256 * MiB
    http_timeout: tuple[float, float] = (10.0, 120.0)
    stop_codespace_on_exit: bool = False
    limits: ArchiveLimits = field(default_factory=ArchiveLimits)
    retry: RetryPolicy = field(default_factory=RetryPolicy)

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Settings:
        env = os.environ if env is None else env

        def get(name: str, default: str | None = None) -> str | None:
            value = env.get(name)
            return value if value not in (None, "") else default

        def number(name: str, default: float, minimum: float, cast=int):
            raw = get(name)
            if raw is None:
                return default
            try:
                value = cast(raw)
            except ValueError as exc:
                raise ConfigError(f"{name} must be a number") from exc
            if value < minimum:
                raise ConfigError(f"{name} must be >= {minimum}")
            return value

        url = get("OFORODO_API_URL")
        token = get("OFORODO_WORKER_TOKEN")
        if not url:
            raise ConfigError("OFORODO_API_URL is required")
        if not token:
            raise ConfigError("OFORODO_WORKER_TOKEN is required")
        validate_api_url(url)
        register_secret(token)

        in_codespace = get("CODESPACES") == "true"
        default_worker_id = get("CODESPACE_NAME") or socket.gethostname()
        max_jobs = get("OFORODO_MAX_JOBS_PER_RUN")
        stop_default = "1" if in_codespace else "0"
        defaults = ArchiveLimits()
        limits = ArchiveLimits(
            max_total_bytes=number("OFORODO_MAX_TOTAL_BYTES", defaults.max_total_bytes, 1),
            max_files=number("OFORODO_MAX_FILES", defaults.max_files, 1),
            max_file_bytes=number("OFORODO_MAX_FILE_BYTES", defaults.max_file_bytes, 1),
            max_ratio=number("OFORODO_MAX_RATIO", defaults.max_ratio, 1, float),
        )
        retry = RetryPolicy(
            max_attempts=number("OFORODO_RETRY_MAX_ATTEMPTS", 6, 1),
            max_delay=number("OFORODO_RETRY_MAX_DELAY", 120.0, 1, float),
            max_inline_wait=number("OFORODO_MAX_INLINE_WAIT", 900.0, 0, float),
        )
        return cls(
            api_base_url=url.rstrip("/"),
            worker_token=token,
            worker_id=get("OFORODO_WORKER_ID", default_worker_id) or default_worker_id,
            work_dir=Path(get("OFORODO_WORK_DIR", ".worker-data") or ".worker-data").expanduser(),
            batch_files=number("OFORODO_BATCH_FILES", 200, 1),
            batch_bytes=number("OFORODO_BATCH_BYTES", 64 * MiB, 1),
            max_concurrency=number("OFORODO_MAX_CONCURRENCY", 2, 1),
            progress_interval=number("OFORODO_PROGRESS_INTERVAL", 10.0, 0.0, float),
            max_jobs_per_run=int(max_jobs) if max_jobs else None,
            min_free_disk_bytes=number("OFORODO_MIN_FREE_DISK_BYTES", 512 * MiB, 0),
            min_free_memory_bytes=number("OFORODO_MIN_FREE_MEMORY_BYTES", 256 * MiB, 0),
            stop_codespace_on_exit=(get("OFORODO_STOP_CODESPACE", stop_default) == "1"),
            limits=limits,
            retry=retry,
        )


def validate_api_url(url: str) -> None:
    parsed = urlparse(url)
    if parsed.scheme == "https" and parsed.hostname:
        return
    if parsed.scheme == "http" and parsed.hostname in LOCAL_HOSTS:
        return  # local development against `wrangler dev` only
    raise ConfigError("OFORODO_API_URL must be https:// (http:// is allowed for localhost only)")
