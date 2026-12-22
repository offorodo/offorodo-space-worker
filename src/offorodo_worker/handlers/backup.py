"""backup: a verified archive of a vault plus a manifest of every file and version.

A backup only counts once the archive was re-read and matched file by file, the manifest was
written and hashed, and the API confirmed what it stored. The worker has no delete capability, so
existing backups can never be removed by it.
"""

from __future__ import annotations

from typing import Any

from ..context import JobContext
from ..errors import ConfigError
from .export_vault import ArchiveBuildHandler


class BackupHandler(ArchiveBuildHandler):
    kind = "backup"
    manifest_kind = "backup"
    schema = {"vault_id": str, "mode": str, "base_backup_id": str, "limits": dict}

    def validate(self, config: dict[str, Any]) -> dict[str, Any]:
        super().validate(config)
        mode = config.get("mode", "full")
        if mode not in ("full", "incremental"):
            raise ConfigError("backup mode must be 'full' or 'incremental'")
        if mode == "incremental" and not config.get("base_backup_id"):
            raise ConfigError("incremental backups need base_backup_id")
        return config

    def manifest_extra(self, ctx: JobContext) -> dict[str, Any]:
        cfg = ctx.job.config
        return {"mode": cfg.get("mode", "full"), "base_backup_id": cfg.get("base_backup_id")}
