"""Token-bucket arithmetic for per-queue rate limits (DECISIONS.md D021).

A queue's limit is a `RateLimit`: a bucket that holds at most `burst` tokens
and gains `rate` tokens per second. Handing a job to a worker takes one token.
The bucket's state is just two values, how many tokens it held and when that
was measured, so this module has no state of its own: the caller keeps the two
values and the functions compute the next ones.

    tokens = refill(tokens, last, now, limit)    # add what accrued since `last`
    granted, tokens = try_take(tokens, limit)    # spend one token if there is one
    last = advance(last, now)                    # store this, never an earlier time

`change_limit` gives the state to keep when a queue's limit is replaced, and
`token_due_at` says when a bucket that refused will next hold a token (D028).
`rate_limit_to_dict` is the JSON shape the command line and the admin API print (D027).

Everything here is pure. Time is passed in, never read, and must be timezone-aware
(D008). Elapsed time is real time: instants are compared in UTC, never as wall-clock
readings. Python subtracts and compares two datetimes that share one `tzinfo` (what
psycopg returns for `timestamptz`) as naive values, which is an hour off across a DST
change. Nothing here touches a backend: the backends keep the state and call these
functions from `claim_or_next_token` (which `claim` goes through) and
`set_rate_limit` (D026, D028).
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from taskq.job import _require_aware

# A bucket's capacity fits a 32-bit integer column, like Job.priority (D020).
MAX_BURST = 2**31 - 1


@dataclass(frozen=True)
class RateLimit:
    """At most `burst` jobs at once, then `rate` jobs per second.

    `rate` is how fast the bucket refills, in tokens (jobs) per second. `burst` is
    the bucket's size, which is also the most jobs a queue that has been idle can
    hand out back to back. A bucket starts full, so a new limit allows `burst` jobs
    at once. Starting from a full bucket, at most `burst + rate * t` jobs are
    granted in the first `t` seconds, and no more than that in any later window of
    `t` seconds either.
    """

    rate: float
    burst: int

    def __post_init__(self) -> None:
        # bool is an int, but True as a bucket size is a bug, not a bucket of one.
        if not isinstance(self.burst, int) or isinstance(self.burst, bool):
            raise ValueError("burst must be an integer")
        if not 1 <= self.burst <= MAX_BURST:
            raise ValueError(f"burst must be between 1 and {MAX_BURST}")
        # `0 < x < inf` is false for NaN, which a plain `rate <= 0` check lets through.
        if not 0 < _as_float(self.rate, "rate") < math.inf:
            raise ValueError("rate must be a positive, finite number of jobs per second")


def rate_limit_to_dict(queue: str, limit: RateLimit | None) -> dict[str, Any]:
    """`limit` as a dict that `json.dumps` accepts: `{"queue", "rate", "burst"}` (D027).

    `rate` is always a float, so the same limit prints the same on every backend
    (Postgres stores a `double precision`; the in-memory backend keeps what it was
    given). `None` gives `rate` and `burst` as `None`: the queue has no limit. The
    command line and the admin HTTP API both use this shape.
    """
    if limit is None:
        return {"queue": queue, "rate": None, "burst": None}
    return {"queue": queue, "rate": float(limit.rate), "burst": limit.burst}


def refill(tokens: float, last: datetime, now: datetime, limit: RateLimit) -> float:
    """The tokens in the bucket at `now`, given `tokens` at `last`.

    Adds `limit.rate` tokens per second for the time between `last` and `now`, and
    never returns more than `limit.burst`; a bucket that holds more than that (the
    limit was lowered since) is cut down to it. If `now` is not after `last` (a
    clock that stepped back, or two callers whose clocks differ a little) no time
    has passed and no tokens are added: a clock that moves backwards never mints
    tokens. Callers must then also keep `last` where it was (store
    `advance(last, now)`), or the time between the two would be counted again once
    the clock catches up.

    `tokens` must be a number from 0 up (ValueError otherwise); `last` and `now`
    must be timezone-aware (ValueError otherwise).
    """
    _require_aware(last, "last")
    _require_aware(now, "now")
    _require_tokens(tokens)
    # Compare instants, not wall-clock readings: two datetimes that share one tzinfo
    # subtract as naive values, so 01:59 and 03:00 across a spring-forward would be
    # an hour and a minute apart instead of one minute.
    elapsed = max((now.astimezone(UTC) - last.astimezone(UTC)).total_seconds(), 0.0)
    return min(float(limit.burst), float(tokens) + limit.rate * elapsed)


def advance(last: datetime, now: datetime) -> datetime:
    """The `last` to store after refilling at `now`: whichever instant is later.

    `refill` counts time from `last`. If the clock stepped back (`now` is before
    `last`), storing `now` would count the stretch between them again once the clock
    catches up, so the bucket keeps the later instant. The comparison is of instants
    (see the module docstring), and the result is in UTC.
    """
    _require_aware(last, "last")
    _require_aware(now, "now")
    return max(last.astimezone(UTC), now.astimezone(UTC))


def try_take(tokens: float, limit: RateLimit) -> tuple[bool, float]:
    """Spend one token if the bucket has one: `(granted, tokens_after)`.

    With at least one whole token it returns `(True, tokens - 1)`. With less it
    returns `(False, tokens)` unchanged: a partial token is kept, not spent, and
    the bucket never goes negative. `limit` caps a bucket that holds more than
    `burst` (the limit was lowered), as `refill` does.
    """
    _require_tokens(tokens)
    held = min(float(limit.burst), float(tokens))
    if held >= 1.0:
        return True, held - 1.0
    return False, held


def token_due_at(tokens: float, last: datetime, limit: RateLimit) -> datetime:
    """The earliest instant at which the bucket `(tokens, last)` holds a whole token.

    This is the first time `try_take(refill(tokens, last, t, limit), limit)`
    grants, rounded up to a microsecond, so a claim made at the returned instant
    is not refused over float rounding. A bucket that already holds a token
    returns `last`. A rate so low that the token would arrive after the year 9999
    returns the last instant a datetime can hold. The result is in UTC.
    """
    _require_aware(last, "last")
    _require_tokens(tokens)
    start = last.astimezone(UTC)
    if tokens >= 1.0:
        return start
    try:
        due = start + timedelta(seconds=(1.0 - tokens) / limit.rate)
        # The division and the multiplication in `refill` each round, so `due`
        # can fall just short. Step forward, doubling, until `refill` agrees.
        step = timedelta(microseconds=1)
        while refill(tokens, start, due, limit) < 1.0:
            due += step
            step *= 2
    except OverflowError:  # the wait is longer than a timedelta or a datetime can hold
        return datetime.max.replace(tzinfo=UTC)
    return due


def change_limit(
    tokens: float, last: datetime, now: datetime, old: RateLimit, new: RateLimit
) -> tuple[float, datetime]:
    """The bucket state `(tokens, last)` to keep when `old` is replaced by `new` at `now`.

    First the bucket is brought up to `now` under the limit it has been running
    under, so time that passed before the change is credited at the old rate and
    cap. Then it is cut down to `new.burst`. Raising a limit therefore does not
    top the bucket up, and setting the same limit again changes nothing: only a
    queue that has no bucket yet starts full (D021, D026). The returned `last` is
    `advance(last, now)`.
    """
    settled = refill(tokens, last, now, old)
    return min(settled, float(new.burst)), advance(last, now)


def _require_tokens(tokens: float) -> None:
    # `0 <= x < inf` is false for NaN too.
    if not 0 <= _as_float(tokens, "tokens") < math.inf:
        raise ValueError("tokens must be a finite number >= 0")


def _as_float(value: float, name: str) -> float:
    """`value` as a float; ValueError if it is not a real number or too big for a float."""
    # bool is an int, but True as a rate or a token count is a bug.
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise ValueError(f"{name} must be a number")
    try:
        return float(value)
    except OverflowError:  # an int beyond the range of a float, e.g. 10**400
        raise ValueError(f"{name} is too large") from None
