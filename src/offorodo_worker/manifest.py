"""Manifest generation and verification (JSON Lines, streamed, deterministic).

Line 1 is a header; every other line is one entry sorted by path. The manifest's SHA-256 covers
the whole file, so the API can verify exactly what the worker saw.
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .errors import CorruptArchive
from .hashing import sha256_file
from .index import FileIndex
from .models import ManifestEntry

SCHEMA = 1


@dataclass(frozen=True)
class ManifestInfo:
    sha256: str
    size: int
    files: int
    folders: int
    bytes: int
    duplicates: int


def _dump(obj: dict[str, Any]) -> bytes:
    return (
        json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False) + "\n"
    ).encode()


def write_manifest(
    index: FileIndex,
    out: Path,
    *,
    job_id: str,
    kind: str,
    extra: dict[str, Any] | None = None,
    now: datetime | None = None,
) -> ManifestInfo:
    totals = index.totals()
    header = {
        "type": "header",
        "schema": SCHEMA,
        "job_id": job_id,
        "kind": kind,
        "generated_at": (now or datetime.now(UTC)).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "files": totals["files"],
        "folders": totals["folders"],
        "bytes": totals["bytes"],
        "duplicates": totals["duplicates"],
        **(extra or {}),
    }
    out.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    with open(out, "wb") as handle:
        handle.write(_dump(header))
        for entry in index.iter_all():
            line: dict[str, Any] = {"path": entry.path, "kind": entry.kind, "size": entry.size}
            if entry.sha256:
                line["sha256"] = entry.sha256
            if entry.version is not None:
                line["version"] = entry.version
            if not entry.include:
                line["include"] = False
            dup = index.duplicate_of(entry.path)
            if dup:
                line["duplicate_of"] = dup
            handle.write(_dump(line))
    digest, size = sha256_file(out)
    return ManifestInfo(
        digest, size, totals["files"], totals["folders"], totals["bytes"], totals["duplicates"]
    )


def read_manifest(path: Path) -> Iterator[dict[str, Any]]:
    """Yield entry dicts (header skipped). Raises CorruptArchive on a malformed file."""
    with open(path, encoding="utf-8") as handle:
        first = handle.readline()
        try:
            header = json.loads(first)
        except ValueError as exc:
            raise CorruptArchive("manifest header is not valid JSON") from exc
        if header.get("type") != "header" or header.get("schema") != SCHEMA:
            raise CorruptArchive("unsupported manifest header")
        for line in handle:
            try:
                yield json.loads(line)
            except ValueError as exc:
                raise CorruptArchive("manifest contains an invalid line") from exc


def read_header(path: Path) -> dict[str, Any]:
    with open(path, encoding="utf-8") as handle:
        try:
            return json.loads(handle.readline())
        except ValueError as exc:
            raise CorruptArchive("manifest header is not valid JSON") from exc


def entries_from_manifest(path: Path) -> Iterator[ManifestEntry]:
    for item in read_manifest(path):
        yield ManifestEntry(
            path=item["path"],
            kind=item["kind"],
            size=int(item.get("size", 0)),
            sha256=item.get("sha256"),
            include=item.get("include", True),
            version=item.get("version"),
        )
