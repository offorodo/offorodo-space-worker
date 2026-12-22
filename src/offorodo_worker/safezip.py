"""Safe handling of untrusted ZIP archives.

Rules enforced before and during extraction:
  * every member path is validated (no traversal, absolute paths, drive letters, backslashes,
    control characters, NULs, over-long or over-deep paths)
  * symlinks, devices, FIFOs and sockets are rejected; encrypted members are rejected
  * entry count is read from the end-of-central-directory record BEFORE zipfile parses the
    directory, so a "million tiny entries" archive cannot exhaust memory
  * declared sizes, total size, per-file size and overall compression ratio are capped, and the
    bytes actually written are capped too (declared sizes can lie)
  * files are created with O_EXCL | O_NOFOLLOW, mode 0600; directories 0700; nothing is executed
Archive contents are never interpreted: bytes are copied exactly (Markdown is not rewritten).
"""

from __future__ import annotations

import contextlib
import hashlib
import os
import re
import stat
import struct
import zipfile
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from .config import ArchiveLimits
from .errors import CorruptArchive, UnsafeArchive

CHUNK = 1024 * 1024
_DRIVE = re.compile(r"^[A-Za-z]:")
_ALLOWED_TYPES = {0, stat.S_IFREG, stat.S_IFDIR}


@dataclass(frozen=True)
class ArchiveScan:
    file_count: int
    folder_count: int
    total_bytes: int


@dataclass(frozen=True)
class ExtractedEntry:
    path: str
    kind: str  # "file" | "folder"
    size: int
    sha256: str | None


@dataclass(frozen=True)
class ExtractResult:
    files: int
    folders: int
    bytes: int


def validate_member_path(name: str, limits: ArchiveLimits) -> str:
    """Return the normalised relative POSIX path (no trailing slash) or raise UnsafeArchive."""
    if not name:
        raise UnsafeArchive("empty member name")
    if "\x00" in name:
        raise UnsafeArchive("member name contains NUL")
    if "\\" in name:
        raise UnsafeArchive(f"backslash in member name: {name!r}")
    if any(ord(c) < 0x20 or ord(c) == 0x7F for c in name):
        raise UnsafeArchive(f"control character in member name: {name!r}")
    if name.startswith("/") or _DRIVE.match(name):
        raise UnsafeArchive(f"absolute path in archive: {name!r}")
    trimmed = name[:-1] if name.endswith("/") else name
    parts = trimmed.split("/")
    for part in parts:
        if part in ("", ".", ".."):
            raise UnsafeArchive(f"unsafe path component in {name!r}")
        if len(part.encode("utf-8", "surrogateescape")) > limits.max_component_bytes:
            raise UnsafeArchive(f"path component too long in {name!r}")
    if len(parts) > limits.max_depth:
        raise UnsafeArchive(f"path too deep: {name!r}")
    if len(trimmed.encode("utf-8", "surrogateescape")) > limits.max_path_bytes:
        raise UnsafeArchive(f"path too long: {name!r}")
    return trimmed


def _eocd_entry_count(path: Path) -> int:
    """Total entry count from the (ZIP64-aware) end-of-central-directory record."""
    size = path.stat().st_size
    with open(path, "rb") as handle:
        tail_len = min(size, 65_535 + 22 + 20)
        handle.seek(size - tail_len)
        tail = handle.read(tail_len)
        pos = tail.rfind(b"PK\x05\x06")
        if pos < 0 or len(tail) - pos < 22:
            raise CorruptArchive("not a ZIP archive (no end-of-central-directory record)")
        total = struct.unpack("<H", tail[pos + 10 : pos + 12])[0]
        if total != 0xFFFF:
            return total
        loc = tail.rfind(b"PK\x06\x07", 0, pos)
        if loc < 0 or len(tail) - loc < 20:
            raise CorruptArchive("ZIP64 record missing")
        eocd64_offset = struct.unpack("<Q", tail[loc + 8 : loc + 16])[0]
        handle.seek(eocd64_offset)
        record = handle.read(56)
        if len(record) < 56 or record[:4] != b"PK\x06\x06":
            raise CorruptArchive("ZIP64 end-of-central-directory record unreadable")
        return struct.unpack("<Q", record[32:40])[0]


def _check_member_type(info: zipfile.ZipInfo) -> None:
    if info.flag_bits & 0x1:
        raise UnsafeArchive(f"encrypted member: {info.filename!r}")
    mode = info.external_attr >> 16
    kind = stat.S_IFMT(mode)
    if kind == stat.S_IFLNK:
        raise UnsafeArchive(f"symlink in archive: {info.filename!r}")
    if kind not in _ALLOWED_TYPES:
        raise UnsafeArchive(f"special file in archive: {info.filename!r}")


def preflight(zip_path: Path, limits: ArchiveLimits) -> ArchiveScan:
    """Validate the whole archive without extracting anything."""
    archive_size = zip_path.stat().st_size
    if archive_size == 0:
        raise CorruptArchive("archive is empty")
    count = _eocd_entry_count(zip_path)
    if count > limits.max_files:
        raise UnsafeArchive(f"too many entries: {count} > {limits.max_files}")
    try:
        zf = zipfile.ZipFile(zip_path)
    except zipfile.BadZipFile as exc:
        raise CorruptArchive(f"not a valid ZIP archive: {exc}") from exc
    files = folders = total = 0
    with zf:
        for info in zf.infolist():
            _check_member_type(info)
            validate_member_path(info.filename, limits)
            if info.is_dir():
                folders += 1
                continue
            files += 1
            if info.file_size > limits.max_file_bytes:
                raise UnsafeArchive(f"file too large: {info.filename!r} ({info.file_size} bytes)")
            total += info.file_size
            if total > limits.max_total_bytes:
                raise UnsafeArchive(f"archive expands beyond {limits.max_total_bytes} bytes")
    if files + folders > limits.max_files:
        raise UnsafeArchive(f"too many entries: {files + folders} > {limits.max_files}")
    if total / archive_size > limits.max_ratio and total > 10 * CHUNK:
        raise UnsafeArchive(
            f"compression ratio {total / archive_size:.0f}:1 exceeds {limits.max_ratio:.0f}:1"
        )
    return ArchiveScan(files, folders, total)


def _ensure_dirs(dest: Path, parts: list[str]) -> Path:
    """Create each directory level with mode 0700, refusing to traverse symlinks."""
    current = dest
    for part in parts:
        current = current / part
        try:
            info = os.lstat(current)
        except FileNotFoundError:
            os.mkdir(current, 0o700)
            continue
        if not stat.S_ISDIR(info.st_mode):
            raise UnsafeArchive(f"path component is not a directory: {current.name!r}")
    return current


def safe_extract(
    zip_path: Path,
    dest: Path,
    limits: ArchiveLimits,
    *,
    on_entry: Callable[[ExtractedEntry], None] | None = None,
    allow_overwrite: bool = False,
    run_preflight: bool = True,
    wanted: Callable[[str, bool], bool] | None = None,
) -> ExtractResult:
    """Extract into `dest` (must be missing or empty unless allow_overwrite)."""
    if run_preflight:
        preflight(zip_path, limits)
    dest.mkdir(parents=True, exist_ok=True, mode=0o700)
    if not allow_overwrite and any(dest.iterdir()):
        raise UnsafeArchive("destination directory is not empty")
    root = os.path.realpath(dest)
    files = folders = total = 0
    try:
        zf = zipfile.ZipFile(zip_path)
    except zipfile.BadZipFile as exc:
        raise CorruptArchive(f"not a valid ZIP archive: {exc}") from exc
    with zf:
        for info in zf.infolist():
            _check_member_type(info)
            rel = validate_member_path(info.filename, limits)
            parts = rel.split("/")
            if wanted and not wanted(rel, info.is_dir()):
                continue
            if info.is_dir():
                _ensure_dirs(dest, parts)
                folders += 1
                if on_entry:
                    on_entry(ExtractedEntry(rel, "folder", 0, None))
                continue
            parent = _ensure_dirs(dest, parts[:-1])
            target = parent / parts[-1]
            if not os.path.realpath(target).startswith(root + os.sep):
                raise UnsafeArchive(f"member escapes destination: {info.filename!r}")
            size, digest = _write_member(zf, info, target, allow_overwrite, limits, total)
            total += size
            files += 1
            if on_entry:
                on_entry(ExtractedEntry(rel, "file", size, digest))
    return ExtractResult(files, folders, total)


def _write_member(
    zf: zipfile.ZipFile,
    info: zipfile.ZipInfo,
    target: Path,
    allow_overwrite: bool,
    limits: ArchiveLimits,
    already_written: int,
) -> tuple[int, str]:
    if allow_overwrite:
        try:
            os.unlink(target)
        except FileNotFoundError:
            pass
        except IsADirectoryError as exc:
            raise UnsafeArchive(f"file replaces a directory: {info.filename!r}") from exc
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(target, flags, 0o600)
    except FileExistsError as exc:
        raise UnsafeArchive(f"duplicate or conflicting entry: {info.filename!r}") from exc
    except IsADirectoryError as exc:
        raise UnsafeArchive(f"file conflicts with a directory: {info.filename!r}") from exc
    digest = hashlib.sha256()
    written = 0
    try:
        with os.fdopen(fd, "wb") as out, zf.open(info) as src:
            while True:
                block = src.read(CHUNK)
                if not block:
                    break
                written += len(block)
                if written > info.file_size or written > limits.max_file_bytes:
                    raise UnsafeArchive(f"member exceeds its declared size: {info.filename!r}")
                if already_written + written > limits.max_total_bytes:
                    raise UnsafeArchive("archive expands beyond the total size limit")
                digest.update(block)
                out.write(block)
        if written != info.file_size:
            raise CorruptArchive(f"size mismatch for {info.filename!r}")
    except zipfile.BadZipFile as exc:
        _discard(target)
        raise CorruptArchive(f"corrupt member {info.filename!r}: {exc}") from exc
    except NotImplementedError as exc:
        _discard(target)
        raise CorruptArchive(f"unsupported compression in {info.filename!r}") from exc
    except BaseException:
        _discard(target)
        raise
    return written, digest.hexdigest()


def _discard(path: Path) -> None:
    with contextlib.suppress(OSError):
        os.unlink(path)
