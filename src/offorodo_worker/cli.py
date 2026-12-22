"""Command line entry point: `offorodo-worker run | doctor | version`."""

from __future__ import annotations

import argparse
import logging
import os
import platform
import signal
import sys
import threading
from dataclasses import replace

import requests

from . import __version__
from .api import PROTOCOL, HttpApiClient
from .codespace import maybe_stop_codespace
from .config import Settings
from .errors import ConfigError
from .redact import install_redaction
from .resources import available_memory_bytes, free_disk_bytes
from .runner import EXIT_CONFIG, Runner

log = logging.getLogger("offorodo_worker")


def setup_logging() -> None:
    level = os.environ.get("OFORODO_LOG_LEVEL", "INFO").upper()
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s"))
    install_redaction(handler)
    log.handlers[:] = [handler]
    log.setLevel(level if level in logging._nameToLevel else "INFO")
    log.propagate = False


def _install_signals(stop: threading.Event) -> None:
    def handle(signum, _frame):
        if stop.is_set():
            log.error("second signal: exiting now (the job lease will expire and be retried)")
            os._exit(130)
        log.warning("signal %s: finishing the in-flight operation, then stopping", signum)
        stop.set()

    signal.signal(signal.SIGTERM, handle)
    signal.signal(signal.SIGINT, handle)


def cmd_run(settings: Settings, max_jobs: int | None) -> int:
    if max_jobs:
        settings = replace(settings, max_jobs_per_run=max_jobs)
    settings.work_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    stop = threading.Event()
    _install_signals(stop)
    api = HttpApiClient(
        settings.api_base_url,
        settings.worker_token,
        settings.worker_id,
        timeout=settings.http_timeout,
    )
    code = Runner(settings, api, stop_event=stop).run()
    maybe_stop_codespace(settings, code, os.environ)
    return code


def cmd_doctor(settings: Settings) -> int:
    mem = available_memory_bytes()
    print(f"offorodo-space-worker {__version__} (protocol {PROTOCOL})")
    print(f"python {platform.python_version()}")
    print(f"api: {settings.api_base_url}   worker id: {settings.worker_id}")
    free_mib = free_disk_bytes(settings.work_dir) // 2**20
    print(f"work dir: {settings.work_dir.resolve()}  free disk: {free_mib} MiB")
    print(f"available memory: {'unknown' if mem is None else f'{mem // 2**20} MiB'}")
    print(f"limits: {settings.limits}")
    try:
        resp = requests.get(settings.api_base_url + "/health", timeout=10, allow_redirects=False)
        print(f"GET /health -> {resp.status_code}")
    except requests.RequestException as exc:
        print(f"GET /health failed: {type(exc).__name__}")
        return 1
    print("note: the worker protocol itself is not checked; see docs/api-protocol-proposal.md")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="offorodo-worker")
    sub = parser.add_subparsers(dest="command")
    run = sub.add_parser("run", help="claim and process jobs until none are left (default)")
    run.add_argument("--max-jobs", type=int, default=None)
    sub.add_parser("doctor", help="check configuration, resources and API reachability")
    sub.add_parser("version")
    args = parser.parse_args(argv)
    command = args.command or "run"
    if command == "version":
        print(__version__)
        return 0
    os.umask(0o077)
    setup_logging()
    try:
        settings = Settings.from_env()
    except ConfigError as exc:
        print(f"configuration error: {exc}", file=sys.stderr)
        return EXIT_CONFIG
    if command == "doctor":
        return cmd_doctor(settings)
    return cmd_run(settings, getattr(args, "max_jobs", None))


if __name__ == "__main__":
    sys.exit(main())
