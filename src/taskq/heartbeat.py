"""Keeping a claim alive while a handler runs (DECISIONS.md D047).

A claim lasts one visibility timeout (D013). A handler that legitimately runs
longer would be reaped while it is still working and run again on another
worker. `ClaimHeartbeat` is a context manager that, on a thread of its own,
calls `Backend.extend_claim` every `interval` seconds for as long as the
`with` block runs, so the timeout only has to cover a worker that has died.
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable
from datetime import datetime, timedelta
from types import TracebackType

from taskq.backend import Backend, ClaimLostError
from taskq.job import Job

logger = logging.getLogger(__name__)

#: A worker extends its claim this many times per visibility timeout unless told
#: otherwise: two heartbeats in a row can fail (a slow or unreachable database)
#: before the claim runs out.
HEARTBEATS_PER_VISIBILITY_TIMEOUT = 3


def default_heartbeat_interval(visibility_timeout: timedelta) -> float:
    """Seconds between heartbeats for a claim that lasts `visibility_timeout`."""
    return visibility_timeout.total_seconds() / HEARTBEATS_PER_VISIBILITY_TIMEOUT


def require_heartbeat_interval(interval: float, visibility_timeout: timedelta) -> None:
    """Raise ValueError unless `interval` is a positive, finite time shorter than the timeout.

    Written as a chained comparison that must be true, so NaN is refused too.
    Zero would turn the heartbeat into a busy loop of UPDATEs, and an interval at
    or above the timeout would let the claim run out before it is extended.
    """
    if not (0 < interval < visibility_timeout.total_seconds()):
        raise ValueError(
            "heartbeat_interval must be a positive number of seconds shorter than "
            "the visibility timeout"
        )


class ClaimHeartbeat:
    """Extends `job`'s claim every `interval` seconds, from `__enter__` to `__exit__`.

    Each beat calls `backend.extend_claim(job, now=clock(), visibility_timeout=...)`.
    What a failing beat does is part of D047: the handler is never interrupted.

    - `ClaimLostError` (the claim was reaped, or the job was claimed again) or
      `KeyError` (the job is gone) ends the heartbeat for good: there is nothing
      left to extend. It is logged once at WARNING, and `claim_lost` is True
      (for callers that use this class directly; `Worker` learns the same thing
      from its refused `ack`/`fail` and logs it as `claim_lost`). Any `KeyError`
      counts, so one raised by a faulty backend ends the heartbeat too.
      The handler keeps running and its `ack`/`fail` is refused as usual.
    - Any other `Exception` (the database is unreachable, say) is logged and the
      next beat tries again, so a short outage costs one beat, not the claim.

    `__exit__` stops the thread and waits for it, so no beat is in flight, or can
    start, once the `with` block has ended: the caller's `ack`/`fail` never races
    an extend, and a handler that raises (even `SystemExit`) does not leave a
    thread extending a claim nobody is working on. The wait has no time limit: a
    beat stuck in a database call that never returns delays the `ack`/`fail`
    that follows, which would wait on the same database anyway (D047).
    """

    def __init__(
        self,
        backend: Backend,
        job: Job,
        *,
        interval: float,
        visibility_timeout: timedelta,
        clock: Callable[[], datetime],
    ) -> None:
        require_heartbeat_interval(interval, visibility_timeout)
        self.claim_lost = False
        self._backend = backend
        self._job = job
        self._interval = interval
        self._visibility_timeout = visibility_timeout
        self._clock = clock
        self._stop = threading.Event()
        self._thread = threading.Thread(
            target=self._run, name=f"taskq-heartbeat-{job.id}", daemon=True
        )

    def __enter__(self) -> ClaimHeartbeat:
        self._thread.start()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self._stop.set()
        self._thread.join()

    def _run(self) -> None:
        # `wait` returns True once stopped, so a stop ends the sleep at once.
        while not self._stop.wait(self._interval):
            if not self.beat():
                return

    def beat(self) -> bool:
        """Extend the claim once. Returns False if no later beat can succeed."""
        extra = {
            "job_id": str(self._job.id),
            "queue": self._job.queue,
            "task": self._job.task,
            "attempt": self._job.attempts,
        }
        try:
            self._backend.extend_claim(
                self._job, now=self._clock(), visibility_timeout=self._visibility_timeout
            )
        except (ClaimLostError, KeyError) as e:
            self.claim_lost = True
            logger.warning(
                "claim lost while the handler was running; its result will be refused: %s",
                e,
                extra=extra,
            )
            return False
        except Exception:
            logger.exception("could not extend the claim; will try again", extra=extra)
        return True
