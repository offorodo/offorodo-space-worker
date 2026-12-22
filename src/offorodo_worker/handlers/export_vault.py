"""vault_export: list -> download+verify -> assemble ZIP -> verify ZIP -> upload ZIP + manifest."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

from .. import pipeline
from ..context import JobContext
from ..errors import IncompleteJob, IntegrityError
from ..hashing import sha256_file
from ..index import FileIndex
from ..manifest import ManifestInfo, write_manifest
from ..resources import require_disk, require_memory
from . import Handler

log = logging.getLogger("offorodo_worker.export")


class ArchiveBuildHandler(Handler):
    """Shared by export and backup (a backup is a verified export plus a richer manifest)."""

    manifest_kind = "vault_export"

    def manifest_extra(self, ctx: JobContext) -> dict[str, Any]:
        return {}

    def run(self, ctx: JobContext) -> dict[str, Any]:
        self.validate(ctx.job.config)
        state = ctx.load_checkpoint()
        ctx.progress.restore(**state.get("counters", {}))
        require_memory(ctx.settings.min_free_memory_bytes)
        job_dir = ctx.job_dir
        staging = job_dir / "staging"
        archive = job_dir / "archive.zip"
        index = FileIndex(job_dir / "index.sqlite")
        try:
            pipeline.collect_entries(ctx, index)
            index.mark_duplicates()
            totals = index.totals()
            ctx.progress.set_totals(totals["entries"], totals["included_bytes"])
            require_disk(
                ctx.settings.work_dir,
                2 * totals["included_bytes"],
                ctx.settings.min_free_disk_bytes,
            )
            index.reset_failed()
            pipeline.stage_files(ctx, index, staging)
            final = pipeline.final_counts(index)
            if final["failed"] or final["unfinished"]:
                raise IncompleteJob(
                    f"{final['failed']} file(s) could not be downloaded and verified",
                    {"counts": final, "failures": index.failures()},
                )
            pipeline.assemble_zip(ctx, index, staging, archive)
            files, folders = pipeline.verify_zip(ctx, index, archive)
            manifest_path = job_dir / "manifest.jsonl"
            manifest = write_manifest(
                index,
                manifest_path,
                job_id=ctx.job.id,
                kind=self.manifest_kind,
                extra=self.manifest_extra(ctx),
            )
            return self._publish(ctx, archive, manifest_path, manifest, files, folders, index)
        finally:
            index.close()

    def _publish(
        self,
        ctx: JobContext,
        archive: Path,
        manifest_path: Path,
        manifest: ManifestInfo,
        files: int,
        folders: int,
        index: FileIndex,
    ) -> dict[str, Any]:
        ctx.phase("publish", "uploading results")
        digest, size = sha256_file(archive)

        def put(role: str, path: Path, sha: str, name: str, expected_size: int):
            ref = ctx.retrying(lambda: ctx.api.upload_artifact(ctx.job, role, path, sha, name))
            if (ref.sha256, ref.size) != (sha, expected_size):
                raise IntegrityError(f"API stored a different {role} than the one sent")
            return ref

        archive_ref = put("archive", archive, digest, "vault.zip", size)
        manifest_ref = put(
            "manifest", manifest_path, manifest.sha256, "manifest.jsonl", manifest.size
        )
        ctx.commit_checkpoint(phase="published", archive_sha256=digest)
        totals = index.totals()
        return {
            "kind": self.kind,
            "archive_artifact": archive_ref.id,
            "archive_sha256": digest,
            "archive_bytes": size,
            "manifest_artifact": manifest_ref.id,
            "manifest_sha256": manifest.sha256,
            "files_in_archive": files,
            "folders_in_archive": folders,
            "files_total": totals["files"],
            "bytes_total": totals["bytes"],
            "duplicates": totals["duplicates"],
        }


class ExportHandler(ArchiveBuildHandler):
    kind = "vault_export"
    manifest_kind = "vault_export"
    schema = {"vault_id": str, "paths": list, "limits": dict}
