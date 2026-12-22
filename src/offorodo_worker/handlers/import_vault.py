"""vault_import: verify the source ZIP, extract it safely, hash, de-duplicate, upload, verify."""

from __future__ import annotations

import logging
import shutil
from pathlib import Path
from typing import Any

from .. import pipeline
from ..context import JobContext
from ..errors import CorruptArchive, IncompleteJob, IntegrityError
from ..hashing import sha256_file
from ..index import FileIndex
from ..manifest import write_manifest
from ..models import ManifestEntry
from ..resources import require_disk, require_memory
from ..safezip import ExtractedEntry, preflight, safe_extract
from . import Handler

log = logging.getLogger("offorodo_worker.import")


def ensure_source(ctx: JobContext, dest: Path) -> str:
    """Download the source ZIP (if absent) and verify size + SHA-256. Returns the SHA-256."""
    info = ctx.retrying(lambda: ctx.api.source_info(ctx.job))

    def fetch() -> str:
        if dest.exists():
            digest, size = sha256_file(dest)
            if (digest, size) == (info.sha256, info.size):
                return digest
            dest.unlink()
        ctx.progress.set_operation("downloading source archive")
        ctx.api.download_source(ctx.job, dest)
        digest, size = sha256_file(dest)
        if (digest, size) != (info.sha256, info.size):
            dest.unlink(missing_ok=True)
            raise IntegrityError("downloaded source does not match its declared size/SHA-256")
        return digest

    return ctx.retrying(fetch)


class ImportHandler(Handler):
    kind = "vault_import"
    schema = {"vault_id": str, "incremental": bool, "limits": dict, "verify_mode": str}

    def run(self, ctx: JobContext) -> dict[str, Any]:
        self.validate(ctx.job.config)
        state = ctx.load_checkpoint()
        ctx.progress.restore(**state.get("counters", {}))
        job_dir = ctx.job_dir
        tree = job_dir / "tree"
        source = job_dir / "source.zip"
        index_path = job_dir / "index.sqlite"
        require_memory(ctx.settings.min_free_memory_bytes)

        ctx.phase("source", "verifying source archive")
        source_sha = ensure_source(ctx, source)
        index = FileIndex(index_path)
        try:
            if not self._tree_is_ready(ctx, index, tree, state, source_sha):
                self._extract(ctx, index, source, tree, source_sha)
            index.reset_failed()
            return self._finish(ctx, index, tree, source_sha)
        finally:
            index.close()

    @staticmethod
    def _tree_is_ready(ctx, index: FileIndex, tree: Path, state, source_sha: str) -> bool:
        if not (state.get("extracted") and state.get("source_sha256") == source_sha):
            return False
        try:
            pipeline.assert_tree_matches_index(tree, index)
        except CorruptArchive as exc:
            log.warning("resume: working tree unusable, re-extracting (%s)", exc)
            return False
        log.info("resume: reusing verified working tree")
        return True

    def _extract(self, ctx: JobContext, index: FileIndex, source: Path, tree: Path, sha: str):
        ctx.phase("extract", "scanning archive")
        scan = preflight(source, ctx.limits)
        require_disk(ctx.settings.work_dir, scan.total_bytes, ctx.settings.min_free_disk_bytes)
        shutil.rmtree(tree, ignore_errors=True)
        index.db.execute("DELETE FROM files")
        index.commit()
        ctx.progress.set_totals(scan.file_count + scan.folder_count, scan.total_bytes)
        ctx.progress.set_operation("extracting archive")
        seen = 0
        last_parent = ""

        def on_entry(item: ExtractedEntry) -> None:
            nonlocal seen, last_parent
            index.add(ManifestEntry(item.path, item.kind, item.size, item.sha256))
            parent = item.path.rsplit("/", 1)[0] if "/" in item.path else ""
            if parent and parent != last_parent:
                parts = parent.split("/")
                for depth in range(1, len(parts) + 1):
                    index.add_folder_if_missing("/".join(parts[:depth]))
                last_parent = parent
            seen += 1
            if seen % 1000 == 0:
                index.commit()
                ctx.check_stop()
                ctx.heartbeat()

        safe_extract(source, tree, ctx.limits, on_entry=on_entry)
        index.commit()
        ctx.progress.set_counter("files_discovered", index.totals()["entries"])
        pipeline.assert_tree_matches_index(tree, index)
        ctx.commit_checkpoint(phase="extracted", extracted=True, source_sha256=sha)

    def _finish(self, ctx: JobContext, index: FileIndex, tree: Path, source_sha: str):
        dupes = index.mark_duplicates()
        totals = index.totals()
        ctx.progress.set_totals(totals["entries"], totals["bytes"])
        manifest_path = ctx.job_dir / "manifest.jsonl"
        manifest = write_manifest(
            index,
            manifest_path,
            job_id=ctx.job.id,
            kind="vault_import",
            extra={"source_sha256": source_sha},
        )
        log.info(
            "manifest: %d files, %d folders, %d duplicate copies",
            manifest.files,
            manifest.folders,
            dupes,
        )
        pipeline.upload_pending(ctx, index, tree)
        pipeline.verify_uploaded(ctx, index, ctx.job.config.get("verify_mode", "api"))

        final = pipeline.final_counts(index)
        if final["failed"] or final["unfinished"]:
            raise IncompleteJob(
                f"{final['failed']} item(s) failed, {final['unfinished']} unfinished",
                {"counts": final, "failures": index.failures()},
            )
        pipeline.assert_tree_matches_index(tree, index)
        artifact = ctx.retrying(
            lambda: ctx.api.upload_artifact(
                ctx.job, "manifest", manifest_path, manifest.sha256, "manifest.jsonl"
            )
        )
        ctx.commit_checkpoint(phase="finalized", manifest_sha256=manifest.sha256)
        return {
            "kind": self.kind,
            "files": manifest.files,
            "folders": manifest.folders,
            "bytes": manifest.bytes,
            "duplicates": manifest.duplicates,
            "verified": final["verified"],
            "skipped": final["skipped"],
            "failed": 0,
            "manifest_sha256": manifest.sha256,
            "manifest_artifact": artifact.id,
            "source_sha256": source_sha,
        }
