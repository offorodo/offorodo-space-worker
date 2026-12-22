"""Per-job runtime context: lease renewal, progress, checkpoints, retries, bounded concurrency."""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable, Iterable
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from pathlib import Path
from typing import Any, TypeVar

from .api import ApiClient
from .checkpoint import CheckpointManager
from .config import ArchiveLimits, Settings
from .errors import (
    AuthError,
    DeferJob,
    Interrupted,
    JobCancelled,
    LeaseLost,
    RetryableError,
)
from .models import Job
from .progress import ProgressTracker
from .retry import RateGate, retry_call

T = TypeVar("T")
R = TypeVar("R")
WAIT_SLICE = 5.0  # seconds; bounds the latency of stop/cancel checks while waiting
FATAL = (LeaseLost, JobCancelled, DeferJob, Interrupted, AuthError)

log = logging.getLogger("offorodo_worker.job")


class JobContext:
    def __init__(
        self,
        *,
        settings: Settings,
        api: ApiClient,
        job: Job,
        job_dir: Path,
        stop_event: threading.Event | None = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ):
        self.settings = settings
        self.api = api
        self.job = job
        self.job_dir = job_dir
        self.stop_event = stop_event or threading.Event()
        self._sleep = sleep
        self._clock = clock
        self.progress = ProgressTracker(clock)
        self.gate = RateGate()
        self.limits: ArchiveLimits = settings.limits.tightened(job.config.get("limits"))
        self.checkpoint = CheckpointManager(
            job.id, job_dir / "checkpoint.json", lambda state: api.save_checkpoint(job, state)
        )
        self._hb_lock = threading.Lock()
        self._last_progress = 0.0

    # -- stop / cancel --------------------------------------------------------------------------
    def stop_requested(self) -> bool:
        return self.stop_event.is_set()

    def check_stop(self) -> None:
        if self.stop_event.is_set():
            raise Interrupted("shutdown requested")

    # -- lease + progress -----------------------------------------------------------------------
    def heartbeat(self, force: bool = False) -> None:
        """Renew the lease when half of it is gone and report progress at the configured interval.
        Network trouble here is tolerated until the lease would actually expire."""
        if not self._hb_lock.acquire(blocking=False):
            return  # another thread is already doing it
        try:
            lease = self.job.lease
            now = time.monotonic()
            if lease.remaining(now) < lease.duration * 0.5:
                try:
                    self.job.lease = self.api.renew_lease(self.job)
                except RetryableError as exc:
                    log.warning("lease renewal failed: %s", exc)
                    if lease.remaining(now) <= 0:
                        raise LeaseLost("lease expired locally and could not be renewed") from exc
            if force or now - self._last_progress >= self.settings.progress_interval:
                try:
                    ack = self.api.report_progress(self.job, self.progress.snapshot())
                    self._last_progress = now
                except RetryableError as exc:
                    log.debug("progress report failed: %s", exc)
                else:
                    if ack.cancel_requested:
                        raise JobCancelled("cancel requested by API")
        finally:
            self._hb_lock.release()

    def phase(self, name: str, operation: str = "") -> None:
        """Enter a new phase and tell the API right away (phases can be shorter than the
        regular progress interval, and the API should always see the transition)."""
        self.progress.set_phase(name, operation)
        self.heartbeat(force=True)

    def wait(self, seconds: float, reason: str) -> None:
        """Sleep in short slices, keeping the lease alive and surfacing the wait as retry state."""
        self.progress.set_retry_state(f"{reason}: waiting {seconds:.0f}s")
        try:
            left = seconds
            while left > 0:
                self.check_stop()
                step = min(left, WAIT_SLICE)
                self._sleep(step)
                left -= step
                self.heartbeat()
        finally:
            self.progress.set_retry_state(None)

    def retrying(self, fn: Callable[[], T]) -> T:
        return retry_call(
            fn, policy=self.settings.retry, wait=self.wait, gate=self.gate, clock=self._clock
        )

    # -- checkpoints ----------------------------------------------------------------------------
    def load_checkpoint(self) -> dict[str, Any]:
        return self.checkpoint.load(self.job.checkpoint)

    def commit_checkpoint(self, **fields: Any) -> None:
        self.checkpoint.update(**fields, counters=self.progress.counters())
        self.retrying(self.checkpoint.commit)


def run_bounded(
    ctx: JobContext,
    items: Iterable[T],
    fn: Callable[[T], R],
    on_result: Callable[[T, R | None, BaseException | None], None],
    concurrency: int,
) -> None:
    """Run `fn` over `items` with at most `concurrency` in flight.

    `on_result` runs on the calling thread. Fatal conditions (lease lost, cancel, defer,
    interrupt, auth) stop new submissions, let in-flight work finish, then re-raise; the item
    that hit them is left untouched so a resume retries it. A stop request is honoured at the next
    submission point: nothing is abandoned mid-operation.
    """
    fatal: BaseException | None = None
    source = iter(items)
    exhausted = False
    pending: dict[Future, Any] = {}
    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        while True:
            while (
                not exhausted
                and fatal is None
                and not ctx.stop_requested()
                and len(pending) < concurrency * 2
            ):
                try:
                    item = next(source)
                except StopIteration:
                    exhausted = True
                    break
                pending[pool.submit(fn, item)] = item
            if not pending:
                break
            done, _ = wait(pending, timeout=1.0, return_when=FIRST_COMPLETED)
            try:
                ctx.heartbeat()
            except FATAL as exc:
                fatal = fatal or exc
            for future in done:
                item = pending.pop(future)
                try:
                    result = future.result()
                except FATAL as exc:
                    fatal = fatal or exc
                except Exception as exc:  # noqa: BLE001 - recorded as an item failure
                    on_result(item, None, exc)
                else:
                    on_result(item, result, None)
    if fatal is not None:
        raise fatal
    if not exhausted:
        raise Interrupted("shutdown requested")
