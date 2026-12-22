"""Disk and memory checks. Codespaces machines are small; never assume headroom."""

from __future__ import annotations

import shutil
from pathlib import Path

from .errors import ResourceError


def available_memory_bytes(meminfo: str = "/proc/meminfo") -> int | None:
    """MemAvailable in bytes, or None where it cannot be determined (non-Linux)."""
    try:
        with open(meminfo, encoding="ascii") as handle:
            for line in handle:
                if line.startswith("MemAvailable:"):
                    return int(line.split()[1]) * 1024
    except (OSError, ValueError, IndexError):
        return None
    return None


def free_disk_bytes(path: Path) -> int:
    path.mkdir(parents=True, exist_ok=True)
    return shutil.disk_usage(path).free


def require_disk(path: Path, needed_bytes: int, reserve_bytes: int) -> None:
    free = free_disk_bytes(path)
    if free < needed_bytes + reserve_bytes:
        raise ResourceError(
            f"not enough free disk: need {needed_bytes + reserve_bytes} bytes "
            f"({needed_bytes} for the job + {reserve_bytes} reserve), have {free}"
        )


def require_memory(min_free_bytes: int) -> None:
    available = available_memory_bytes()
    if available is not None and available < min_free_bytes:
        raise ResourceError(
            f"not enough free memory: need {min_free_bytes} bytes available, have {available}"
        )
