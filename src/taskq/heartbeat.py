"""Keeping a claim alive while a handler runs (DECISIONS.md D047).

A claim lasts one visibility timeout (D013). A handler that legitimately runs
longer would be reaped while it is still working and run again on another
worker. `ClaimHeartbeat` is a context manager that, on a thread of its own,
calls `Backend.extend_claim` every `interval` seconds for as long as the
`with` block runs, so the timeout only has to cover a worker that has died.
`max_run_time` bounds how long that may go on, so a handler that hangs forever
loses its claim in the end (D048).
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


def require_max_run_time(max_run_time: timedelta | None, visibility_timeout: timedelta) -> None:
    """Raise ValueError unless `max_run_time` is None or at least the visibility timeout.

    A claim lasts one timeout with no heartbeat at all, so a limit below that
    could not take effect: the job would be reaped after the timeout, not after
    the limit. Refusing it says so, rather than quietly running longer.
    """
    if max_run_time is not None and max_run_time < visibility_timeout:
        raise ValueError(
            "max_run_time must be at least the visibility timeout (a claim lasts that long "
            "without a heartbeat), or None for no limit"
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

    With `max_run_time` the heartbeat stops extending once the `with` block has
    run that long by `clock`, counted from `__enter__`, which is when the handler
    starts, a moment after the claim. The first beat at or after the limit logs
    one WARNING (once per heartbeat thread: the thread ends there), sets
    `run_time_exceeded`, and does not extend. The claim then runs out and the job
    may be reaped like any other (D013). The handler is not interrupted (a
    thread cannot be stopped safely); if the claim has been reaped by the time
    it returns, its `ack`/`fail` is refused as a lost claim, and if not, it
    succeeds. The limit is checked at beats, so the claim ends between about
    `max_run_time` and `max_run_time + visibility_timeout` after the handler
    started (D048). The limit is checked before the extend, so a claim that was
    already lost to the reaper is reported as `run_time_exceeded`, not as
    `claim_lost`, once the limit has passed: the two flags are not exclusive.
    """

    def __init__(
        self,
        backend: Backend,
        job: Job,
        *,
        interval: float,
        visibility_timeout: timedelta,
        clock: Callable[[], datetime],
        max_run_time: timedelta | None = None,
    ) -> None:
        require_heartbeat_interval(interval, visibility_timeout)
        require_max_run_time(max_run_time, visibility_timeout)
        self.claim_lost = False
        self.run_time_exceeded = False
        #: When the limit is reached, set on entering the block; None for no limit.
        self._deadline: datetime | None = None
        self._max_run_time = max_run_time
        self._limit_seconds = None if max_run_time is None else max_run_time.total_seconds()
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
        if self._max_run_time is not None:
            try:
                self._deadline = self._clock() + self._max_run_time
            except OverflowError:
                # A limit so large that the deadline is past the last representable
                # time (`timedelta` takes far more than `datetime` can hold): it can
                # never be reached, so it is no limit. Raising here would run as a
                # handler failure and never start the handler.
                self._deadline = None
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
            now = self._clock()
            if self._deadline is not None and now >= self._deadline:
                self.run_time_exceeded = True
                logger.warning(
                    "handler has run for max_run_time (%s seconds); its claim is no longer "
                    "extended, so the job may be reaped when the claim runs out",
                    self._limit_seconds,
                    extra=extra,
                )
                return False
            self._backend.extend_claim(
                self._job, now=now, visibility_timeout=self._visibility_timeout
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
