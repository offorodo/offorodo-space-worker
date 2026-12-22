"""Progress accounting. Percent and ETA are only reported when they can be computed honestly."""

from __future__ import annotations

import threading
import time
from collections.abc import Callable

from .models import Progress

MIN_ETA_SECONDS = 5.0  # don't extrapolate from a few seconds of data


class ProgressTracker:
    def __init__(self, clock: Callable[[], float] = time.monotonic):
        self._clock = clock
        self._lock = threading.Lock()
        self._p = Progress()
        self._total_bytes: int | None = None
        self._session_start = clock()
        self._start_items = 0
        self._start_bytes = 0

    def set_phase(self, phase: str, operation: str = "") -> None:
        with self._lock:
            self._p.phase = phase
            self._p.current_operation = operation

    def set_operation(self, operation: str) -> None:
        with self._lock:
            self._p.current_operation = operation

    def set_retry_state(self, state: str | None) -> None:
        with self._lock:
            self._p.retry_state = state

    def set_totals(self, items: int | None, total_bytes: int | None = None) -> None:
        with self._lock:
            self._p.total_items = items
            self._total_bytes = total_bytes

    def restore(self, **counters: int) -> None:
        """Seed counters from a checkpoint after a resume (the ETA rate ignores them)."""
        with self._lock:
            for name, value in counters.items():
                if hasattr(self._p, name):
                    setattr(self._p, name, int(value))
            self._p.completed_items = self._p.files_uploaded + self._p.files_skipped
            self._p.failed_items = self._p.files_failed
            self._p.files_processed = self._p.completed_items + self._p.files_failed
            self._start_items = self._p.completed_items + self._p.failed_items
            self._start_bytes = self._p.bytes_processed
            self._session_start = self._clock()

    def add(self, **deltas: int) -> None:
        with self._lock:
            for name, delta in deltas.items():
                setattr(self._p, name, getattr(self._p, name) + delta)
            self._p.completed_items = self._p.files_uploaded + self._p.files_skipped
            self._p.failed_items = self._p.files_failed
            self._p.files_processed = self._p.completed_items + self._p.files_failed

    def set_counter(self, name: str, value: int) -> None:
        with self._lock:
            setattr(self._p, name, int(value))

    def counters(self) -> dict[str, int]:
        with self._lock:
            p = self._p
            return {
                "files_discovered": p.files_discovered,
                "files_uploaded": p.files_uploaded,
                "files_skipped": p.files_skipped,
                "files_failed": p.files_failed,
                "bytes_processed": p.bytes_processed,
                "bytes_uploaded": p.bytes_uploaded,
            }

    def snapshot(self) -> Progress:
        with self._lock:
            p = Progress(**self._p.as_dict())
            done = p.completed_items + p.failed_items
            if p.total_items:
                p.percent = round(100.0 * done / p.total_items, 2)
            elapsed = self._clock() - self._session_start
            if p.retry_state is None and elapsed >= MIN_ETA_SECONDS:
                if self._total_bytes:
                    gained = p.bytes_processed - self._start_bytes
                    remaining = self._total_bytes - p.bytes_processed
                elif p.total_items:
                    gained = done - self._start_items
                    remaining = p.total_items - done
                else:
                    gained = remaining = 0
                if gained > 0 and remaining >= 0:
                    p.eta_seconds = round(remaining / (gained / elapsed), 1)
            return p
