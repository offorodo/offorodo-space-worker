"""Checkpoints: small JSON state, written locally first (atomic) and then to the API.

The API is the source of truth. The local copy is a write-ahead mirror so that progress made
while the API was unreachable is not lost. On load the copy with the higher `seq` wins.
Checkpoints hold counters, phase and cursors only; per-file state lives in the local index.
"""

from __future__ import annotations

import json
import os
from collections.abc import Callable
from pathlib import Path
from typing import Any

from .errors import PermanentError

SCHEMA = 1
MAX_BYTES = 64 * 1024


def _valid(state: Any, job_id: str) -> bool:
    return (
        isinstance(state, dict)
        and state.get("schema") == SCHEMA
        and state.get("job_id") == job_id
        and isinstance(state.get("seq"), int)
    )


def atomic_write_json(path: Path, data: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    tmp = path.with_name(path.name + ".tmp")
    payload = json.dumps(data, sort_keys=True, separators=(",", ":")).encode()
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "wb") as handle:
        handle.write(payload)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(tmp, path)
    dir_fd = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(dir_fd)
    finally:
        os.close(dir_fd)


class CheckpointManager:
    def __init__(
        self,
        job_id: str,
        local_path: Path,
        save_remote: Callable[[dict[str, Any]], None] | None = None,
    ):
        self.job_id = job_id
        self.local_path = local_path
        self._save_remote = save_remote
        self.state: dict[str, Any] = {"schema": SCHEMA, "job_id": job_id, "seq": 0}

    def load(self, remote: dict[str, Any] | None) -> dict[str, Any]:
        """Adopt the newest valid checkpoint among the API's and the local mirror."""
        candidates: list[dict[str, Any]] = []
        if _valid(remote, self.job_id):
            candidates.append(remote)  # type: ignore[arg-type]
        try:
            local = json.loads(self.local_path.read_text(encoding="utf-8"))
            if _valid(local, self.job_id):
                candidates.append(local)
        except (OSError, ValueError):
            pass  # missing or corrupt mirror: ignore, never trust
        if candidates:
            self.state = dict(max(candidates, key=lambda s: s["seq"]))
        return self.state

    def get(self, key: str, default: Any = None) -> Any:
        return self.state.get(key, default)

    def update(self, **fields: Any) -> None:
        self.state.update(fields)

    def commit(self) -> None:
        """Persist locally (durable), then to the API. A remote failure propagates so the caller
        can retry; the local copy is already safe by then."""
        self.state["seq"] = int(self.state.get("seq", 0)) + 1
        size = len(json.dumps(self.state, separators=(",", ":")).encode())
        if size > MAX_BYTES:
            raise PermanentError(f"checkpoint too large ({size} bytes); keep per-file state local")
        atomic_write_json(self.local_path, self.state)
        if self._save_remote is not None:
            self._save_remote(dict(self.state))
