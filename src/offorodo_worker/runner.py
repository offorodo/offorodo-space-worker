"""Claim -> run -> report loop. Exits when the API has no more work for us."""

from __future__ import annotations

import logging
import shutil
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

from .api import ApiClient
from .config import Settings
from .context import JobContext
from .errors import (
    AuthError,
    DeferJob,
    IncompleteJob,
    Interrupted,
    JobCancelled,
    LeaseLost,
    PermanentError,
    RetryableError,
)
from .handlers import Handler, default_handlers
from .models import Job
from .redact import install_redaction, redact
from .retry import retry_call

log = logging.getLogger("offorodo_worker.runner")

EXIT_OK, EXIT_JOB_FAILED, EXIT_CONFIG, EXIT_TEMPFAIL = 0, 1, 2, 75


def _log_tail(path: Path, lines: int = 50) -> list[str]:
    try:
        return [redact(x.rstrip()) for x in path.read_text(errors="replace").splitlines()[-lines:]]
    except OSError:
        return []


def _clean(job_dir: Path, keep: tuple[str, ...]) -> None:
    """Remove a job's working files, keeping only the named ones. Never follows symlinks."""
    if not job_dir.is_dir():
        return
    for child in job_dir.iterdir():
        if child.name in keep:
            continue
        if child.is_dir() and not child.is_symlink():
            shutil.rmtree(child, ignore_errors=True)
        else:
            child.unlink(missing_ok=True)


class Runner:
    def __init__(
        self,
        settings: Settings,
        api: ApiClient,
        handlers: dict[str, Handler] | None = None,
        stop_event: threading.Event | None = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ):
        self.settings = settings
        self.api = api
        self.handlers = handlers if handlers is not None else default_handlers()
        self.stop_event = stop_event or threading.Event()
        self._sleep = sleep
        self._clock = clock

    def run(self) -> int:
        exit_code = EXIT_OK
        processed = 0
        log.info(
            "worker %s starting; job kinds: %s", self.settings.worker_id, sorted(self.handlers)
        )
        while not self.stop_event.is_set():
            if self.settings.max_jobs_per_run and processed >= self.settings.max_jobs_per_run:
                log.info("reached max jobs for this run")
                break
            try:
                job = retry_call(
                    lambda: self.api.claim_job(sorted(self.handlers)),
                    policy=self.settings.retry,
                    wait=lambda s, why: self._sleep(s),
                )
            except AuthError as exc:
                log.critical("the API rejected the worker credential: %s", exc)
                return EXIT_CONFIG
            except PermanentError as exc:
                log.error("cannot claim jobs: %s", exc)
                return EXIT_JOB_FAILED
            except (RetryableError, DeferJob) as exc:
                log.error("API unreachable while claiming: %s", exc)
                return EXIT_TEMPFAIL
            if job is None:
                log.info("no authorized jobs pending; exiting")
                break
            processed += 1
            code = self.process(job)
            if code == EXIT_TEMPFAIL:
                return code
            if code == EXIT_CONFIG:
                return code
            exit_code = max(exit_code, code)
        return EXIT_TEMPFAIL if self.stop_event.is_set() and exit_code == EXIT_OK else exit_code

    # ------------------------------------------------------------------------------------------
    def process(self, job: Job) -> int:
        job_dir = self.settings.work_dir / "jobs" / job.id
        job_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        log_path = job_dir / "job.log"
        file_handler = logging.FileHandler(log_path, encoding="utf-8")
        file_handler.setFormatter(
            logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s")
        )
        install_redaction(file_handler)
        root = logging.getLogger("offorodo_worker")
        root.addHandler(file_handler)
        try:
            return self._process(job, job_dir, log_path)
        finally:
            root.removeHandler(file_handler)
            file_handler.close()

    def _process(self, job: Job, job_dir: Path, log_path: Path) -> int:
        log.info("claimed job %s (%s), retry %d", job.id, job.kind, job.retry_count)
        handler = self.handlers.get(job.kind)
        if handler is None:
            self._report(lambda: self.api.release_job(job, f"unsupported job kind {job.kind!r}"))
            return EXIT_JOB_FAILED
        ctx = JobContext(
            settings=self.settings,
            api=self.api,
            job=job,
            job_dir=job_dir,
            stop_event=self.stop_event,
            sleep=self._sleep,
            clock=self._clock,
        )
        try:
            ctx.heartbeat(force=True)
            result = handler.run(ctx)
            verdict = ctx.retrying(lambda: self.api.complete_job(job, result))
            if verdict.accepted:
                log.info("job %s completed and confirmed by the API", job.id)
                _clean(job_dir, keep=("job.log",))
                return EXIT_OK
            log.error("API did not accept the result of job %s: %s", job.id, verdict.reason)
            return EXIT_JOB_FAILED
        except LeaseLost as exc:
            log.error("lease lost for job %s; stopping without reporting: %s", job.id, exc)
            return EXIT_JOB_FAILED
        except JobCancelled:
            log.warning("job %s was cancelled; discarding working files", job.id)
            self._report(lambda: self.api.acknowledge_cancel(job))
            _clean(job_dir, keep=("job.log",))
            return EXIT_OK
        except Interrupted:
            log.warning("interrupted; state is checkpointed, releasing job %s", job.id)
            self._report(lambda: self.api.release_job(job, "worker interrupted"))
            return EXIT_TEMPFAIL
        except DeferJob as exc:
            log.warning("deferring job %s: %s", job.id, exc)
            reason, retry_after = exc.reason, exc.retry_after
            self._report(lambda: self.api.release_job(job, reason, retry_after))
            return EXIT_TEMPFAIL
        except IncompleteJob as exc:
            log.error("job %s incomplete: %s", job.id, exc)
            self._fail(job, str(exc), True, {**exc.details, "log_tail": _log_tail(log_path)})
            return EXIT_JOB_FAILED
        except AuthError as exc:
            log.critical("credential rejected during job %s: %s", job.id, exc)
            return EXIT_CONFIG
        except PermanentError as exc:
            log.error("job %s failed permanently: %s", job.id, exc)
            self._fail(
                job, f"{type(exc).__name__}: {exc}", False, {"log_tail": _log_tail(log_path)}
            )
            _clean(job_dir, keep=("job.log",))
            return EXIT_JOB_FAILED
        except RetryableError as exc:
            log.error("job %s failed after retries: %s", job.id, exc)
            self._fail(job, f"{type(exc).__name__}: {exc}", True, {"log_tail": _log_tail(log_path)})
            return EXIT_JOB_FAILED
        except Exception as exc:  # noqa: BLE001 - a bug must not leave the job claimed silently
            log.exception("unexpected error in job %s", job.id)
            self._fail(
                job,
                f"internal error ({type(exc).__name__})",
                True,
                {"log_tail": _log_tail(log_path)},
            )
            return EXIT_JOB_FAILED

    def _fail(self, job: Job, error: str, retryable: bool, details: dict[str, Any]) -> None:
        self._report(lambda: self.api.fail_job(job, error, retryable=retryable, details=details))

    @staticmethod
    def _report(fn: Callable[[], object]) -> None:
        """Reporting must never mask the original outcome."""
        try:
            fn()
        except Exception as exc:  # noqa: BLE001
            log.warning("could not report to the API: %s", exc)
