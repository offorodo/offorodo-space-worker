"""Streaming SHA-256 helpers. Nothing here reads a whole file into memory."""

from __future__ import annotations

import hashlib
from pathlib import Path
from typing import BinaryIO

CHUNK = 1024 * 1024


def sha256_stream(stream: BinaryIO, chunk_size: int = CHUNK) -> tuple[str, int]:
    digest = hashlib.sha256()
    total = 0
    while True:
        block = stream.read(chunk_size)
        if not block:
            break
        digest.update(block)
        total += len(block)
    return digest.hexdigest(), total


def sha256_file(path: Path | str, chunk_size: int = CHUNK) -> tuple[str, int]:
    """Return (hex digest, size in bytes)."""
    with open(path, "rb") as handle:
        return sha256_stream(handle, chunk_size)


def is_sha256_hex(value: object) -> bool:
    return (
        isinstance(value, str) and len(value) == 64 and all(c in "0123456789abcdef" for c in value)
    )
