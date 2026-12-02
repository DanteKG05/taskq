"""Token-bucket arithmetic for per-queue rate limits (DECISIONS.md D021).

A queue's limit is a `RateLimit`: a bucket that holds at most `burst` tokens
and gains `rate` tokens per second. Handing a job to a worker takes one token.
The bucket's state is just two values, how many tokens it held and when that
was measured, so this module has no state of its own: the caller keeps the two
values and the functions compute the next ones.

    tokens = refill(tokens, last, now, limit)    # add what accrued since `last`
    granted, tokens = try_take(tokens, limit)    # spend one token if there is one
    last = max(last, now)                        # store this, never an earlier time

Everything here is pure. Time is passed in, never read, and must be timezone-aware
(D008). Nothing here touches a backend: applying a limit in `claim` is a later change
that builds on these functions.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import datetime

from taskq.job import _require_aware

# A bucket's capacity fits a 32-bit integer column, like Job.priority (D020).
MAX_BURST = 2**31 - 1


@dataclass(frozen=True)
class RateLimit:
    """At most `burst` jobs at once, then `rate` jobs per second.

    `rate` is how fast the bucket refills, in tokens (jobs) per second. `burst` is
    the bucket's size, which is also the most jobs a queue that has been idle can
    hand out back to back. A bucket starts full, so a new limit allows `burst` jobs
    at once. In any window of `t` seconds at most `burst + rate * t` jobs are
    granted.
    """

    rate: float
    burst: int

    def __post_init__(self) -> None:
        # bool is an int, but True as a bucket size is a bug, not a bucket of one.
        if not isinstance(self.burst, int) or isinstance(self.burst, bool):
            raise ValueError("burst must be an integer")
        if not 1 <= self.burst <= MAX_BURST:
            raise ValueError(f"burst must be between 1 and {MAX_BURST}")
        # `not rate > 0` also rejects NaN, which a plain `rate <= 0` would let through.
        if isinstance(self.rate, bool) or not isinstance(self.rate, int | float):
            raise ValueError("rate must be a number")
        if not self.rate > 0 or math.isinf(self.rate):
            raise ValueError("rate must be a positive, finite number of jobs per second")


def refill(tokens: float, last: datetime, now: datetime, limit: RateLimit) -> float:
    """The tokens in the bucket at `now`, given `tokens` at `last`.

    Adds `limit.rate` tokens per second for the time between `last` and `now`, and
    never returns more than `limit.burst`; a bucket that holds more than that (the
    limit was lowered since) is cut down to it. If `now` is not after `last` (a
    clock that stepped back, or two callers whose clocks differ a little) no time
    has passed and no tokens are added: a clock that moves backwards never mints
    tokens. Callers must then also keep `last` where it was (store
    `max(last, now)`), or the time between the two would be counted again once the
    clock catches up.

    `tokens` must be a number from 0 up (ValueError otherwise); `last` and `now`
    must be timezone-aware (ValueError otherwise).
    """
    _require_aware(last, "last")
    _require_aware(now, "now")
    _require_tokens(tokens)
    elapsed = max((now - last).total_seconds(), 0.0)
    return min(float(limit.burst), tokens + limit.rate * elapsed)


def try_take(tokens: float, limit: RateLimit) -> tuple[bool, float]:
    """Spend one token if the bucket has one: `(granted, tokens_after)`.

    With at least one whole token it returns `(True, tokens - 1)`. With less it
    returns `(False, tokens)` unchanged: a partial token is kept, not spent, and
    the bucket never goes negative. `limit` caps a bucket that holds more than
    `burst` (the limit was lowered), as `refill` does.
    """
    _require_tokens(tokens)
    tokens = min(float(limit.burst), tokens)
    if tokens >= 1.0:
        return True, tokens - 1.0
    return False, tokens


def _require_tokens(tokens: float) -> None:
    # `not tokens >= 0` also rejects NaN.
    if not tokens >= 0 or math.isinf(tokens):
        raise ValueError("tokens must be a finite number >= 0")
