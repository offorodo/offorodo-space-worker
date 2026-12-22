"""restore: rebuild a vault state from a backup manifest + archive chain, then upload it.

Safety rules: the manifest and every archive are checksum-verified first; archives are extracted
with the same untrusted-archive protections as imports; the merged tree must match the manifest
exactly (every file present with the right SHA-256, no extra files); and the worker refuses to
touch an existing target unless the API explicitly set overwrite_authorized.
"""

from __future__ import annotations

import logging
import shutil
from typing import Any

from .. import pipeline
from ..context import JobContext
from ..errors import ConfigError, CorruptArchive, IncompleteJob, IntegrityError, PermanentError
from ..hashing import is_sha256_hex, sha256_file
from ..index import FileIndex
from ..manifest import entries_from_manifest, read_header, write_manifest
from ..recovery import layer_filter, listing
from ..resources import require_disk, require_memory
from ..safezip import preflight, safe_extract
from . import Handler

log = logging.getLogger("offorodo_worker.restore")


class RestoreHandler(Handler):
    kind = "restore"
    schema = {
        "vault_id": str,
        "target_vault_id": str,
        "target_exists": bool,
        "overwrite_authorized": bool,
        "manifest_artifact": str,
        "manifest_sha256": str,
        "archives": list,
        "limits": dict,
        "verify_mode": str,
    }

    def validate(self, config: dict[str, Any]) -> dict[str, Any]:
        super().validate(config)
        if not config.get("manifest_artifact") or not is_sha256_hex(config.get("manifest_sha256")):
            raise ConfigError("restore needs manifest_artifact and manifest_sha256")
        archives = config.get("archives")
        if not archives:
            raise ConfigError("restore needs at least one archive")
        for item in archives:
            if not (
                isinstance(item, dict)
                and isinstance(item.get("id"), str)
                and is_sha256_hex(item.get("sha256"))
                and isinstance(item.get("size"), int)
            ):
                raise ConfigError("each archive needs id, sha256 and size")
        if config.get("target_exists") and not config.get("overwrite_authorized"):
            raise PermanentError("restore target already exists and overwrite is not authorized")
        return config

    def run(self, ctx: JobContext) -> dict[str, Any]:
        cfg = self.validate(ctx.job.config)
        state = ctx.load_checkpoint()
        ctx.progress.restore(**state.get("counters", {}))
        require_memory(ctx.settings.min_free_memory_bytes)
        job_dir = ctx.job_dir
        tree = job_dir / "tree"
        manifest_path = job_dir / "backup-manifest.jsonl"
        index = FileIndex(job_dir / "index.sqlite")
        try:
            if not (state.get("restored_tree") and tree.is_dir()):
                self._fetch_and_merge(ctx, cfg, manifest_path, tree)
                self._load_index(ctx, index, manifest_path)
                self._verify_tree(ctx, index, manifest_path, tree)
                ctx.commit_checkpoint(phase="restored_tree", restored_tree=True)
            index.reset_failed()
            index.mark_duplicates()
            totals = index.totals()
            ctx.progress.set_totals(totals["entries"], totals["bytes"])
            pipeline.upload_pending(ctx, index, tree)
            pipeline.verify_uploaded(ctx, index, cfg.get("verify_mode", "api"))
            final = pipeline.final_counts(index)
            if final["failed"] or final["unfinished"]:
                raise IncompleteJob(
                    f"{final['failed']} item(s) failed, {final['unfinished']} unfinished",
                    {"counts": final, "failures": index.failures()},
                )
            report = write_manifest(
                index, job_dir / "restore-report.jsonl", job_id=ctx.job.id, kind="restore_report"
            )
            artifact = ctx.retrying(
                lambda: ctx.api.upload_artifact(
                    ctx.job,
                    "manifest",
                    job_dir / "restore-report.jsonl",
                    report.sha256,
                    "restore-report.jsonl",
                )
            )
            return {
                "kind": self.kind,
                "files": report.files,
                "folders": report.folders,
                "bytes": report.bytes,
                "verified": final["verified"],
                "skipped": final["skipped"],
                "failed": 0,
                "restored_from_manifest_sha256": cfg["manifest_sha256"],
                "report_artifact": artifact.id,
                "report_sha256": report.sha256,
            }
        finally:
            index.close()

    def _fetch_and_merge(self, ctx: JobContext, cfg: dict, manifest_path, tree) -> None:
        ctx.phase("fetch", "downloading backup manifest")

        def get(artifact_id: str, dest, sha: str, size: int | None):
            def attempt():
                dest.unlink(missing_ok=True)
                ctx.api.download_artifact(ctx.job, artifact_id, dest)
                digest, got = sha256_file(dest)
                if digest != sha or (size is not None and got != size):
                    dest.unlink(missing_ok=True)
                    raise IntegrityError(f"artifact {artifact_id} does not match its checksum")

            ctx.retrying(attempt)

        get(cfg["manifest_artifact"], manifest_path, cfg["manifest_sha256"], None)
        read_header(manifest_path)
        kinds = listing(manifest_path)
        shutil.rmtree(tree, ignore_errors=True)
        for n, item in enumerate(cfg["archives"], 1):
            ctx.check_stop()
            ctx.phase("extract", f"archive {n}/{len(cfg['archives'])}")
            zip_path = ctx.job_dir / f"archive-{n}.zip"
            get(item["id"], zip_path, item["sha256"], item["size"])
            scan = preflight(zip_path, ctx.limits)
            require_disk(ctx.settings.work_dir, scan.total_bytes, ctx.settings.min_free_disk_bytes)
            safe_extract(
                zip_path,
                tree,
                ctx.limits,
                allow_overwrite=True,
                run_preflight=False,
                wanted=layer_filter(kinds, newest=n == len(cfg["archives"])),
            )
            zip_path.unlink()  # free disk before the next archive

    def _load_index(self, ctx: JobContext, index: FileIndex, manifest_path) -> None:
        index.db.execute("DELETE FROM files")
        for entry in entries_from_manifest(manifest_path):
            if entry.kind == "file" and not is_sha256_hex(entry.sha256):
                raise CorruptArchive(f"manifest entry without checksum: {entry.path!r}")
            index.add(_restorable(entry))
        index.commit()
        ctx.progress.set_counter("files_discovered", index.totals()["entries"])

    def _verify_tree(self, ctx: JobContext, index: FileIndex, manifest_path, tree) -> None:
        """The merged tree must match the manifest exactly."""
        ctx.phase("verify", "checking restored files against the manifest")
        header = read_header(manifest_path)
        files, _folders, _bytes = pipeline.walk_counts(tree)
        if files != header.get("files"):
            raise CorruptArchive(
                f"archives contain {files} files but the manifest lists {header.get('files')}"
            )
        for n, entry in enumerate(index.iter_all()):
            if n % 500 == 0:
                ctx.check_stop()
                ctx.heartbeat()
            target = tree / entry.path
            if entry.kind == "folder":
                if not target.is_dir():
                    raise CorruptArchive(f"missing folder {entry.path!r}")
                continue
            if not target.is_file():
                raise CorruptArchive(f"backup chain is incomplete: {entry.path!r} is missing")
            digest, size = sha256_file(target)
            if (digest, size) != (entry.sha256, entry.size):
                raise CorruptArchive(f"restored content differs from manifest: {entry.path!r}")


def _restorable(entry):
    """Backups may flag unchanged files include=False; a restore needs every file."""
    from dataclasses import replace

    return replace(entry, include=True)
