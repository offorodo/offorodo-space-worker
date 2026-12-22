"""Retry with capped exponential backoff, honouring explicit provider rate-limit instructions."""

from __future__ import annotations

import random
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import TypeVar

from .errors import DeferJob, RateLimited, RetryableError

T = TypeVar("T")


@dataclass(frozen=True)
class RetryPolicy:
    max_attempts: int = 6
    base_delay: float = 1.0
    factor: float = 2.0
    max_delay: float = 120.0
    jitter: float = 0.25
    max_rate_limit_attempts: int = 20
    # A provider wait longer than this is not slept through: the job is deferred instead,
    # because sleeping would burn Codespaces compute quota.
    max_inline_wait: float = 900.0


def backoff_delay(policy: RetryPolicy, attempt: int, rng: random.Random | None = None) -> float:
    """Delay before retry number `attempt` (1-based); never exceeds policy.max_delay."""
    rng = rng or random
    raw = policy.base_delay * (policy.factor ** (attempt - 1))
    raw *= 1 + rng.uniform(0, policy.jitter)
    return min(policy.max_delay, raw)


class RateGate:
    """Shared across worker threads: once one thread is told to wait, all of them wait."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._until = 0.0

    def block_for(self, seconds: float, now: float) -> None:
        with self._lock:
            self._until = max(self._until, now + seconds)

    def remaining(self, now: float) -> float:
        with self._lock:
            return max(0.0, self._until - now)


def retry_call(
    fn: Callable[[], T],
    *,
    policy: RetryPolicy,
    wait: Callable[[float, str], None],
    gate: RateGate | None = None,
    clock: Callable[[], float] = time.monotonic,
    rng: random.Random | None = None,
) -> T:
    """Call `fn`, retrying RetryableError. `wait(seconds, reason)` performs the sleeping so the
    caller can keep renewing leases and reporting progress while waiting.

    RateLimited with an explicit retry_after waits at least that long. If that exceeds
    policy.max_inline_wait, DeferJob is raised instead of sleeping.
    """
    attempts = 0
    rate_attempts = 0
    while True:
        if gate is not None:
            pause = gate.remaining(clock())
            if pause > 0:
                wait(pause, "rate-limited")
        try:
            return fn()
        except RateLimited as exc:
            rate_attempts += 1
            delay = exc.retry_after
            if delay is None:
                delay = backoff_delay(policy, rate_attempts, rng)
            if delay > policy.max_inline_wait:
                raise DeferJob(delay, "provider rate limit") from exc
            if rate_attempts >= policy.max_rate_limit_attempts:
                raise
            if gate is not None:
                gate.block_for(delay, clock())
            wait(delay, "rate-limited")
        except RetryableError:
            attempts += 1
            if attempts >= policy.max_attempts:
                raise
            wait(backoff_delay(policy, attempts, rng), "retrying")
