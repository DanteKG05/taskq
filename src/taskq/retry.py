"""Retry backoff: how long a failed job waits before it is due again.

`Backoff` is exponential backoff with full jitter and a cap (DECISIONS.md
D012). After the n-th failed attempt the delay is drawn uniformly from
`[0, min(cap, base * 2 ** (n - 1))]`. `retry_at` turns the delay into the time
to pass to `Backend.fail(..., retry_at=...)`:

    retry_at = backoff.retry_at(claimed.attempts, now=now)
    backend.fail(claimed.id, error, retry_at=retry_at)

Delays are whole microseconds, the precision of a Postgres `timestamptz`, so
the time a job becomes due is the same in every backend.
"""

from __future__ import annotations

import random
from dataclasses import dataclass
from datetime import datetime, timedelta

from taskq.job import _require_aware_now

_MICROSECOND = timedelta(microseconds=1)


@dataclass(frozen=True)
class Backoff:
    """Exponential backoff with full jitter, capped at `cap`.

    `base` is the ceiling after the first failed attempt; the ceiling doubles
    with each further attempt until it reaches `cap`.
    """

    base: timedelta = timedelta(seconds=1)
    cap: timedelta = timedelta(minutes=10)

    def __post_init__(self) -> None:
        if self.base < _MICROSECOND:
            raise ValueError("base must be at least one microsecond")
        if self.cap < self.base:
            raise ValueError("cap must be >= base")

    def ceiling(self, attempt: int) -> timedelta:
        """The largest delay after failed attempt number `attempt` (1-based)."""
        return timedelta(microseconds=self._ceiling_us(attempt))

    def delay(self, attempt: int, *, rng: random.Random | None = None) -> timedelta:
        """A random delay in `[0, ceiling(attempt)]`, both ends included.

        `attempt` is the number of the attempt that just failed, i.e. the
        claimed job's `attempts` (the claim counted it). Pass a seeded `rng`
        for reproducible delays; the default is the `random` module's shared
        generator.
        """
        ceiling_us = self._ceiling_us(attempt)
        randint = rng.randint if rng is not None else random.randint
        return timedelta(microseconds=randint(0, ceiling_us))

    def retry_at(
        self,
        attempt: int,
        *,
        now: datetime | None = None,
        rng: random.Random | None = None,
    ) -> datetime:
        """When a job whose attempt number `attempt` just failed is due again.

        `now + delay(attempt)`. `now` defaults to the current time and must
        be timezone-aware (ValueError otherwise), like `claim`'s `now`: both
        are on the workers' clock (DECISIONS.md D009, D012).
        """
        return _require_aware_now(now) + self.delay(attempt, rng=rng)

    def _ceiling_us(self, attempt: int) -> int:
        if attempt < 1:
            raise ValueError("attempt must be >= 1")
        base_us = self.base // _MICROSECOND
        cap_us = self.cap // _MICROSECOND
        # Integer arithmetic, so a large `attempt` cannot overflow. base_us >= 1,
        # so shifting by cap_us.bit_length() already reaches the cap; clamping
        # the shift keeps the intermediate number small.
        shift = min(attempt - 1, cap_us.bit_length())
        return min(cap_us, base_us << shift)
