"""Job handlers. To add a job type: subclass Handler, set `kind`, and register it below."""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any

from ..context import JobContext
from ..errors import ConfigError


class Handler(ABC):
    kind: str
    # config key -> accepted Python type(s). Anything else in a job config is rejected.
    schema: dict[str, type | tuple[type, ...]] = {}

    def validate(self, config: dict[str, Any]) -> dict[str, Any]:
        unknown = set(config) - set(self.schema)
        if unknown:
            raise ConfigError(f"unknown job config key(s): {', '.join(sorted(unknown))}")
        for key, value in config.items():
            expected = self.schema[key]
            if isinstance(value, bool) and expected is not bool:
                raise ConfigError(f"job config {key!r} has the wrong type")
            if not isinstance(value, expected):
                raise ConfigError(f"job config {key!r} has the wrong type")
        mode = config.get("verify_mode", "api")
        if mode not in ("api", "download"):
            raise ConfigError("verify_mode must be 'api' or 'download'")
        return config

    @abstractmethod
    def run(self, ctx: JobContext) -> dict[str, Any]:
        """Do the work and return the result summary. Must raise IncompleteJob if any item
        failed; it must never return normally for an incomplete job."""


def default_handlers() -> dict[str, Handler]:
    from .backup import BackupHandler
    from .export_vault import ExportHandler
    from .import_vault import ImportHandler
    from .restore import RestoreHandler

    handlers = [ImportHandler(), ExportHandler(), BackupHandler(), RestoreHandler()]
    return {h.kind: h for h in handlers}
