"""`AttemptMetrics`: an attempt observer that keeps counts and total durations (D033).

Pass an instance as the `observer` of a `Worker` or `WorkerPool` (D032) and read
the numbers with `snapshot()`. It only keeps the numbers: rendering them for
Prometheus, or serving them over HTTP, is built on top of the snapshot.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass

from taskq.worker import AttemptResult, Outcome


@dataclass(frozen=True)
class AttemptTotals:
    """What `AttemptMetrics` has seen for one (queue, task, outcome)."""

    queue: str
    task: str
    outcome: Outcome
    #: How many finished attempts were reported.
    attempts: int
    #: The sum of those attempts' `duration_ms` (the handler's run time only).
    duration_ms: float


class AttemptMetrics:
    """Counts finished attempts per (queue, task, outcome) and sums their handler durations.

    An instance is a valid `AttemptObserver`: call it with each `AttemptResult`.
    It is safe to share between the threads of a `WorkerPool`, which call it
    concurrently; updates and `snapshot()` take the same lock. The totals only
    ever grow, as Prometheus counters do, and are lost when the process exits.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._totals: dict[tuple[str, str, Outcome], tuple[int, float]] = {}

    def __call__(self, attempt: AttemptResult) -> None:
        key = (attempt.queue, attempt.task, attempt.outcome)
        with self._lock:
            attempts, duration_ms = self._totals.get(key, (0, 0.0))
            self._totals[key] = (attempts + 1, duration_ms + attempt.duration_ms)

    def snapshot(self) -> list[AttemptTotals]:
        """The totals so far, one entry per (queue, task, outcome) seen, sorted by queue, then task,
        then outcome (alphabetically: `claim_lost`, `dead`, `retrying`, `succeeded`).

        The entries are taken together, so they describe one moment, and a later
        attempt does not change a snapshot already returned. A combination that
        has not happened yet has no entry.
        """
        with self._lock:
            items = list(self._totals.items())
        return [
            AttemptTotals(queue, task, outcome, attempts, duration_ms)
            for (queue, task, outcome), (attempts, duration_ms) in sorted(items)
        ]
