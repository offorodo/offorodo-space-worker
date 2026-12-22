"""Upload / verify pipeline shared by import and restore, plus archive-building steps shared by
export and backup. Everything works from the on-disk index in bounded batches."""

from __future__ import annotations

import hashlib
import logging
import os
import shutil
import zipfile
from dataclasses import replace
from datetime import datetime
from pathlib import Path

from .context import FATAL, JobContext, run_bounded
from .errors import CorruptArchive, IntegrityError, PermanentError
from .hashing import CHUNK, is_sha256_hex
from .index import FAILED, PENDING, SKIPPED, STAGED, UPLOADED, VERIFIED, FileIndex
from .models import ManifestEntry
from .redact import redact
from .safezip import validate_member_path

log = logging.getLogger("offorodo_worker.pipeline")
_ACTIONS = {"upload", "skip_unchanged", "skip_duplicate", "conflict"}


def _short(exc: BaseException) -> str:
    return redact(f"{type(exc).__name__}: {exc}")[:300]


# --------------------------------------------------------------------------------------------
# Local tree checks
# --------------------------------------------------------------------------------------------
def walk_counts(root: Path) -> tuple[int, int, int]:
    """(files, folders, bytes) actually on disk under root. Symlinks are never followed."""
    files = folders = total = 0
    stack = [root]
    while stack:
        with os.scandir(stack.pop()) as it:
            for entry in it:
                if entry.is_symlink():
                    raise CorruptArchive(f"unexpected symlink in working tree: {entry.name!r}")
                if entry.is_dir(follow_symlinks=False):
                    folders += 1
                    stack.append(Path(entry.path))
                elif entry.is_file(follow_symlinks=False):
                    files += 1
                    total += entry.stat(follow_symlinks=False).st_size
    return files, folders, total


def assert_tree_matches_index(root: Path, index: FileIndex) -> None:
    """Independent check that what is on disk is exactly what the index (and manifest) claims."""
    if not root.is_dir():
        raise CorruptArchive("working tree is missing")
    files, folders, total = walk_counts(root)
    want = index.totals()
    if (files, folders, total) != (want["files"], want["folders"], want["bytes"]):
        raise CorruptArchive(
            f"working tree differs from index: disk has {files} files/{folders} folders/"
            f"{total} bytes, index has {want['files']}/{want['folders']}/{want['bytes']}"
        )


# --------------------------------------------------------------------------------------------
# Upload (import / restore)
# --------------------------------------------------------------------------------------------
def upload_pending(ctx: JobContext, index: FileIndex, root: Path) -> None:
    """Upload every pending entry, honouring the API's per-file plan."""
    ctx.phase("upload", "uploading files")
    s = ctx.settings
    while True:
        ctx.check_stop()
        batch = index.next_batch("", PENDING, s.batch_files, s.batch_bytes)
        if not batch:
            return
        decisions = ctx.retrying(lambda b=batch: ctx.api.plan_files(ctx.job, b))
        folders: list[ManifestEntry] = []
        files: list[ManifestEntry] = []
        for entry in batch:
            action = decisions[entry.path].action
            reason = decisions[entry.path].reason
            if action not in _ACTIONS:
                _fail(ctx, index, entry, f"unknown plan action {action!r}")
            elif action in ("skip_unchanged", "skip_duplicate"):
                index.mark(entry.path, SKIPPED)
                ctx.progress.add(files_skipped=1, bytes_processed=entry.size)
            elif action == "conflict":
                _fail(
                    ctx, index, entry, f"conflict: {reason or 'exists; overwrite not authorized'}"
                )
            else:
                (folders if entry.kind == "folder" else files).append(entry)
        for entry in folders:  # parents first, serially
            ctx.check_stop()
            try:
                stored = ctx.retrying(lambda e=entry: _put(ctx, e, None))
            except FATAL:
                raise
            except Exception as exc:  # noqa: BLE001 - recorded as an item failure
                _fail(ctx, index, entry, _short(exc))
            else:
                _upload_one_result(ctx, index, entry, stored)
        ctx.progress.set_operation(f"uploading {len(files)} files")
        run_bounded(
            ctx,
            files,
            lambda e: ctx.retrying(lambda: _put(ctx, e, root / e.path)),
            lambda e, stored, exc: _record_upload(ctx, index, e, stored, exc),
            s.max_concurrency,
        )
        index.commit()
        ctx.commit_checkpoint(phase="upload")
        ctx.heartbeat()


def _put(ctx: JobContext, entry: ManifestEntry, path: Path | None):
    if path is not None:
        try:
            if path.stat().st_size != entry.size:
                raise PermanentError("local file size changed since extraction")
        except FileNotFoundError as exc:
            raise PermanentError("local file is missing") from exc
    stored = ctx.api.upload_file(ctx.job, entry, path)
    if entry.kind == "file" and (stored.sha256 != entry.sha256 or stored.size != entry.size):
        raise IntegrityError("API reports different size/checksum than the file sent")
    return stored


def _upload_one_result(ctx, index, entry, stored) -> None:
    index.mark(entry.path, UPLOADED, file_ref=stored.file_ref)
    ctx.progress.add(files_uploaded=1, bytes_uploaded=entry.size, bytes_processed=entry.size)


def _record_upload(ctx, index, entry, stored, exc) -> None:
    if exc is not None:
        _fail(ctx, index, entry, _short(exc))
    else:
        _upload_one_result(ctx, index, entry, stored)


def _fail(ctx: JobContext, index: FileIndex, entry: ManifestEntry, message: str) -> None:
    log.error("item failed: %s (%s)", entry.path, message)
    index.mark(entry.path, FAILED, error=message)
    ctx.progress.add(files_failed=1)


# --------------------------------------------------------------------------------------------
# Verify
# --------------------------------------------------------------------------------------------
def verify_uploaded(ctx: JobContext, index: FileIndex, mode: str) -> None:
    """Ask the API to confirm every uploaded entry; in 'download' mode also re-read the bytes."""
    ctx.phase("verify", "verifying stored files")
    s = ctx.settings
    while True:
        ctx.check_stop()
        batch = index.next_batch("", UPLOADED, s.batch_files, 1 << 62)
        if not batch:
            return
        results = ctx.retrying(lambda b=batch: ctx.api.verify_files(ctx.job, [e.path for e in b]))
        to_check: list[ManifestEntry] = []
        for entry in batch:
            res = results[entry.path]
            good = res.ok and (
                entry.kind == "folder" or (res.sha256 == entry.sha256 and res.size == entry.size)
            )
            if not good:
                _unverify(index, ctx, entry, res.message or "API verification failed")
            elif mode == "download" and entry.kind == "file":
                to_check.append(replace(entry, file_ref=index.file_ref(entry.path)))
            else:
                index.mark(entry.path, VERIFIED)
        if to_check:
            run_bounded(
                ctx,
                to_check,
                lambda e: ctx.retrying(lambda: _redownload_check(ctx, e)),
                lambda e, _r, exc: (
                    _unverify(index, ctx, e, _short(exc)) if exc else index.mark(e.path, VERIFIED)
                ),
                s.max_concurrency,
            )
        index.commit()
        ctx.commit_checkpoint(phase="verify")


def _unverify(index: FileIndex, ctx: JobContext, entry: ManifestEntry, message: str) -> None:
    index.mark(entry.path, FAILED, error=f"verification failed: {message}")
    ctx.progress.add(files_failed=1, files_uploaded=-1)


def _redownload_check(ctx: JobContext, entry: ManifestEntry) -> None:
    ref = entry.file_ref  # resolved on the coordinating thread; the index is not thread-safe
    if not ref:
        raise PermanentError("API gave no file reference to re-download for verification")
    digest = hashlib.sha256()
    size = 0
    for block in ctx.api.iter_file(ctx.job, ref):
        digest.update(block)
        size += len(block)
    if size != entry.size or digest.hexdigest() != entry.sha256:
        raise IntegrityError("re-downloaded content does not match the original checksum")


def final_counts(index: FileIndex) -> dict[str, int]:
    c = index.counts()
    return {
        "verified": c[VERIFIED],
        "skipped": c[SKIPPED],
        "staged": c[STAGED],
        "failed": c[FAILED],
        "unfinished": c[PENDING] + c[UPLOADED],
    }


# --------------------------------------------------------------------------------------------
# Export / backup: list -> stage -> assemble -> verify
# --------------------------------------------------------------------------------------------
def collect_entries(ctx: JobContext, index: FileIndex) -> None:
    """Page the API's entry listing into the local index (bounded memory, resumable).

    Every attempt re-lists, so a retried job reflects the vault as it is now; entries whose
    content is unchanged keep the work already done, and vanished entries are dropped.
    """
    ctx.phase("listing", "listing vault contents")
    cursor = None
    if (
        index.has_entries()
        and ctx.checkpoint.get("listing") == "in_progress"
        and ctx.checkpoint.get("list_cursor")
    ):
        cursor = ctx.checkpoint.get("list_cursor")  # crashed mid-listing: continue the same pass
    else:
        index.begin_listing()
    while True:
        ctx.check_stop()
        page, cursor = ctx.retrying(lambda c=cursor: ctx.api.list_export_entries(ctx.job, c))
        for entry in page:
            validate_member_path(entry.path, ctx.limits)
            if entry.kind not in ("file", "folder"):
                raise PermanentError("API supplied an entry of unknown kind")
            if (
                entry.kind == "file"
                and entry.include
                and not (
                    is_sha256_hex(entry.sha256)
                    and entry.file_ref
                    and entry.size <= ctx.limits.max_file_bytes
                )
            ):
                raise PermanentError("API supplied an incomplete or oversized file entry")
            index.add(entry)
        index.commit()
        ctx.progress.set_counter("files_discovered", index.totals()["entries"])
        ctx.commit_checkpoint(phase="listing", listing="in_progress", list_cursor=cursor)
        ctx.heartbeat()
        if cursor is None:
            break
    dropped = index.end_listing()
    if dropped:
        log.info("%d entries disappeared since the previous attempt", dropped)
    ctx.commit_checkpoint(phase="listed", listing="done", list_cursor=None)


def _staged_path(staging: Path, entry: ManifestEntry) -> Path:
    return staging / hashlib.sha256(entry.path.encode("utf-8")).hexdigest()


def stage_files(ctx: JobContext, index: FileIndex, staging: Path) -> None:
    """Download every included file to local staging, verifying size and SHA-256."""
    ctx.phase("download", "downloading files")
    staging.mkdir(parents=True, exist_ok=True, mode=0o700)
    s = ctx.settings
    while True:
        ctx.check_stop()
        batch = index.next_batch("", PENDING, s.batch_files, s.batch_bytes)
        if not batch:
            return
        for entry in (e for e in batch if e.kind == "folder"):
            index.mark(entry.path, STAGED)
            ctx.progress.add(files_uploaded=1)
        files = [e for e in batch if e.kind == "file"]
        run_bounded(
            ctx,
            files,
            lambda e: ctx.retrying(lambda: _download_one(ctx, e, _staged_path(staging, e))),
            lambda e, _r, exc: _record_stage(ctx, index, e, exc),
            s.max_concurrency,
        )
        index.commit()
        ctx.commit_checkpoint(phase="download")
        ctx.heartbeat()


def _download_one(ctx: JobContext, entry: ManifestEntry, dest: Path) -> None:
    part = dest.with_name(dest.name + ".part")
    digest = hashlib.sha256()
    size = 0
    try:
        with open(part, "wb") as out:
            for block in ctx.api.iter_file(ctx.job, entry.file_ref or ""):
                digest.update(block)
                size += len(block)
                if size > entry.size:
                    break
                out.write(block)
        if size != entry.size or digest.hexdigest() != entry.sha256:
            raise IntegrityError(
                f"downloaded bytes do not match recorded checksum for {entry.path!r}"
            )
        os.replace(part, dest)
    finally:
        part.unlink(missing_ok=True)


def _record_stage(ctx, index, entry, exc) -> None:
    if exc is not None:
        _fail(ctx, index, entry, _short(exc))
        return
    index.mark(entry.path, STAGED)
    ctx.progress.add(files_uploaded=1, bytes_processed=entry.size)


def assemble_zip(ctx: JobContext, index: FileIndex, staging: Path, out_zip: Path) -> None:
    """Build the archive from staged files. Local-only, so a restart just redoes it."""
    ctx.phase("assemble", "building archive")
    part = out_zip.with_name(out_zip.name + ".part")
    part.unlink(missing_ok=True)
    with zipfile.ZipFile(part, "w", zipfile.ZIP_DEFLATED, allowZip64=True) as zf:
        for n, entry in enumerate(index.iter_all(only_included=True)):
            if n % 500 == 0:
                ctx.check_stop()
                ctx.heartbeat()
            stamp = _zip_time(entry.mtime)
            if entry.kind == "folder":
                info = zipfile.ZipInfo(entry.path + "/", stamp)
                info.external_attr = (0o40755 << 16) | 0x10
                zf.writestr(info, b"")
                continue
            source = _staged_path(staging, entry)
            if not source.exists():
                index.mark(entry.path, PENDING)
                index.commit()
                raise IntegrityError(f"staged file missing for {entry.path!r}; will re-download")
            info = zipfile.ZipInfo(entry.path, stamp)
            info.compress_type = zipfile.ZIP_DEFLATED
            info.external_attr = 0o100644 << 16
            with open(source, "rb") as src, zf.open(info, "w", force_zip64=True) as dst:
                shutil.copyfileobj(src, dst, CHUNK)
    os.replace(part, out_zip)


def _zip_time(mtime: float | None) -> tuple[int, int, int, int, int, int]:
    if mtime is None or mtime < 315532800:  # before 1980-01-01: ZIP cannot represent it
        return (1980, 1, 1, 0, 0, 0)
    t = datetime.fromtimestamp(mtime)
    return (t.year, t.month, t.day, t.hour, t.minute, t.second - t.second % 2)


def verify_zip(ctx: JobContext, index: FileIndex, zip_path: Path) -> tuple[int, int]:
    """Re-read the finished archive and compare every member to the expected entries.
    Returns (files, folders)."""
    ctx.phase("verify", "verifying archive")
    files = folders = 0
    expected = index.iter_all(only_included=True)
    with zipfile.ZipFile(zip_path) as zf:
        for n, info in enumerate(zf.infolist()):
            if n % 500 == 0:
                ctx.check_stop()
                ctx.heartbeat()
            want = next(expected, None)
            if want is None:
                raise CorruptArchive("archive has more members than expected")
            name = info.filename.rstrip("/")
            if name != want.path or info.is_dir() != (want.kind == "folder"):
                raise CorruptArchive(f"archive member {info.filename!r} != expected {want.path!r}")
            if want.kind == "folder":
                folders += 1
                continue
            digest = hashlib.sha256()
            size = 0
            with zf.open(info) as handle:
                for block in iter(lambda h=handle: h.read(CHUNK), b""):
                    digest.update(block)
                    size += len(block)
            if size != want.size or digest.hexdigest() != want.sha256:
                raise CorruptArchive(f"archive content mismatch for {want.path!r}")
            files += 1
    if next(expected, None) is not None:
        raise CorruptArchive("archive has fewer members than expected")
    return files, folders
