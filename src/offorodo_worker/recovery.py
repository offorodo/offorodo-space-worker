"""Rebuild and check a backup chain. Used by the restore job and by the offline commands."""

from __future__ import annotations

import os
import tempfile
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from .config import ArchiveLimits
from .errors import CorruptArchive, IntegrityError
from .hashing import sha256_file
from .manifest import entries_from_manifest, read_header
from .pipeline import walk_counts
from .safezip import safe_extract, validate_member_path


@dataclass(frozen=True)
class RecoveryReport:
    files: int
    folders: int
    bytes: int


def listing(manifest_path: Path) -> dict[str, str]:
    """path -> kind for everything the backup says must exist."""
    return {e.path: e.kind for e in entries_from_manifest(manifest_path)}


def layer_filter(kinds: dict[str, str], *, newest: bool) -> Callable[[str, bool], bool]:
    """Choose which members of one archive in the chain to extract.

    Older archives may hold files that were deleted, renamed or turned into folders since, so
    those are skipped. The newest archive must not hold anything its own manifest omits.
    """

    def wanted(path: str, is_dir: bool) -> bool:
        if kinds.get(path) == ("folder" if is_dir else "file"):
            return True
        if newest:
            raise CorruptArchive(f"newest archive holds an entry not in the manifest: {path!r}")
        return False

    return wanted


def _rebuild(
    manifest: Path, archives: list[Path], tree: Path, limits: ArchiveLimits
) -> RecoveryReport:
    header = read_header(manifest)
    kinds = listing(manifest)
    for path in kinds:
        validate_member_path(path, limits)
    for n, archive in enumerate(archives, 1):
        safe_extract(
            archive,
            tree,
            limits,
            allow_overwrite=True,
            wanted=layer_filter(kinds, newest=n == len(archives)),
        )
    total = 0
    for entry in entries_from_manifest(manifest):
        target = tree / entry.path
        if entry.kind == "folder":
            if not target.is_dir():
                raise CorruptArchive(f"missing folder {entry.path!r}")
            continue
        if not target.is_file():
            raise CorruptArchive(f"backup chain is incomplete: {entry.path!r} is missing")
        digest, size = sha256_file(target)
        if (digest, size) != (entry.sha256, entry.size):
            raise CorruptArchive(f"content differs from the manifest: {entry.path!r}")
        total += size
    files, folders, _ = walk_counts(tree)
    if files != header.get("files"):
        raise CorruptArchive(f"found {files} files, manifest header says {header.get('files')}")
    return RecoveryReport(files, folders, total)


def recover(
    manifest: Path,
    archives: list[Path],
    out: Path | None,
    limits: ArchiveLimits,
    *,
    manifest_sha256: str | None = None,
) -> RecoveryReport:
    """Verify a backup chain; with `out`, also leave the rebuilt files there.

    Work happens in a scratch directory that is renamed to `out` only after every check passes,
    so a bad backup never leaves a partial result and existing files are never overwritten.
    """
    if manifest_sha256 and sha256_file(manifest)[0] != manifest_sha256.lower():
        raise IntegrityError("manifest does not match the expected SHA-256")
    if out is not None:
        if out.is_symlink() or (out.exists() and (not out.is_dir() or any(out.iterdir()))):
            raise IntegrityError(f"output must be a new or empty directory: {out}")
        out.parent.mkdir(parents=True, exist_ok=True)
    parent = out.parent if out is not None else None
    with tempfile.TemporaryDirectory(dir=parent, prefix=".recover-") as scratch:
        tree = Path(scratch) / "tree"
        report = _rebuild(manifest, archives, tree, limits)
        if out is not None:
            os.replace(tree, out)
    return report
