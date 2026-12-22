"""Optional: stop this Codespace after a clean run so it stops consuming free-tier hours.

This is a plain `gh codespace stop` of the *current* codespace, run once at exit. It is not a
keepalive and does not try to outlast any provider limit. If it fails (the default in-Codespace
token usually lacks the `codespace` scope) we only log; the idle timeout stops the machine anyway.
"""

from __future__ import annotations

import logging
import re
import shutil
import subprocess  # noqa: S404 - fixed argv, no shell
from collections.abc import Callable, Mapping

from .config import Settings

log = logging.getLogger("offorodo_worker.codespace")
_NAME = re.compile(r"^[A-Za-z0-9._-]{1,100}$")


def maybe_stop_codespace(
    settings: Settings,
    exit_code: int,
    env: Mapping[str, str],
    run: Callable[..., object] = subprocess.run,
    which: Callable[[str], str | None] = shutil.which,
) -> bool:
    if not settings.stop_codespace_on_exit or exit_code == 2:
        return False
    name = env.get("CODESPACE_NAME", "")
    if not _NAME.match(name):
        log.info("not in a Codespace (or unusual name); nothing to stop")
        return False
    if not which("gh"):
        log.info("gh CLI not found; the idle timeout will stop this Codespace")
        return False
    result = run(
        ["gh", "codespace", "stop", "-c", name], capture_output=True, text=True, timeout=90
    )
    code = getattr(result, "returncode", 1)
    if code != 0:
        log.warning(
            "could not stop the Codespace (exit %s); it will stop at its idle timeout. "
            "To enable stopping, give `gh` a token with the codespace scope.",
            code,
        )
        return False
    log.info("Codespace stop requested")
    return True
