"""The single-worker run loop: claim a job, run its handler, ack or fail it.

A `Worker` takes jobs from one queue of a `Backend` and runs each with the
handler its `TaskRegistry` has for the job's task name:

- the handler returns: the job is acked (SUCCEEDED);
- the handler raises an `Exception`, or no handler is registered: the job is
  failed with the error text, so the backend requeues it while attempts
  remain and marks it DEAD after that.

Handler exceptions never escape the loop. Errors from the backend itself
(e.g. the database is unreachable) do, so a misconfigured worker stops
instead of spinning; the one exception is a job whose claim was lost while it
ran (see `Worker.run_once`). Design notes are in DECISIONS.md D011.
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable
from datetime import UTC, datetime

from taskq.backend import Backend
from taskq.job import JobStatus
from taskq.registry import TaskRegistry

logger = logging.getLogger(__name__)

# Log level of the one record written per job attempt, by outcome.
_OUTCOME_LEVELS = {
    "succeeded": logging.INFO,
    "retrying": logging.WARNING,
    "dead": logging.ERROR,
    "claim_lost": logging.WARNING,
}


def _utc_now() -> datetime:
    return datetime.now(UTC)


class Worker:
    """Runs jobs from one queue until `stop()` is called.

    `idle_wait` is how long to wait, in seconds, after a claim finds no job
    before trying again. Keep it short: `claim` returning None means no due job
    is available *right now*, not that the queue is empty (on Postgres, due
    jobs row-locked by another session are skipped, D009). After a job is
    processed the next claim happens at once, so a backlog drains without
    waiting.

    `clock` supplies the `now` passed to `claim` (which jobs are due), and
    `wait` performs the idle wait. Both are injectable so tests are
    deterministic; by default `wait` waits on the worker's stop event, so
    `stop()` ends an idle wait immediately.
    """

    def __init__(
        self,
        backend: Backend,
        registry: TaskRegistry,
        *,
        queue: str = "default",
        idle_wait: float = 0.5,
        clock: Callable[[], datetime] = _utc_now,
        wait: Callable[[float], object] | None = None,
    ) -> None:
        if idle_wait <= 0:
            # Zero would turn an empty queue into a busy loop of claims.
            raise ValueError("idle_wait must be > 0")
        self.backend = backend
        self.registry = registry
        self.queue = queue
        self.idle_wait = idle_wait
        self._clock = clock
        self._stopping = threading.Event()
        self._wait = wait if wait is not None else self._stopping.wait

    def stop(self) -> None:
        """Ask `run()` to return after the job in progress, if any, is finished.

        Safe to call from another thread, and before `run()` starts (it then
        returns without claiming anything). A stopped worker stays stopped.
        """
        self._stopping.set()

    def run(self) -> None:
        """Claim and run jobs until `stop()` is called."""
        logger.info("worker started", extra={"queue": self.queue})
        while not self._stopping.is_set():
            if not self.run_once():
                self._wait(self.idle_wait)
        logger.info("worker stopped", extra={"queue": self.queue})

    def run_once(self) -> bool:
        """Claim one due job and run it to completion. Returns False if none was claimed.

        Exceptions from the handler are recorded with `fail`. If `ack` or
        `fail` reports that the job is no longer RUNNING (KeyError or
        ValueError, D010), the claim was lost while the handler ran; the
        result is logged and dropped, since the job's state now belongs to
        whoever changed it. `BaseException`s that are not `Exception`s
        (KeyboardInterrupt, SystemExit) propagate and leave the job RUNNING.
        """
        job = self.backend.claim(self.queue, now=self._clock())
        if job is None:
            return False

        started = time.monotonic()
        handler = self.registry.get(job.task)
        exc: Exception | None = None
        error: str | None = None
        if handler is None:
            error = f"no handler registered for task {job.task!r}"
        else:
            try:
                handler(job)
            except Exception as e:
                exc = e
                # The job keeps a one-line summary; the traceback goes to the log.
                error = f"{type(e).__qualname__}: {e}"

        try:
            if error is None:
                self.backend.ack(job.id)
                outcome = "succeeded"
            else:
                failed = self.backend.fail(job.id, error)
                outcome = "dead" if failed.status is JobStatus.DEAD else "retrying"
        except (KeyError, ValueError):
            outcome = "claim_lost"
        duration_ms = round((time.monotonic() - started) * 1000, 3)

        extra: dict[str, object] = {
            "job_id": str(job.id),
            "queue": job.queue,
            "task": job.task,
            "attempt": job.attempts,
            "outcome": outcome,
            "duration_ms": duration_ms,
        }
        if error is not None:
            extra["error"] = error
        logger.log(
            _OUTCOME_LEVELS[outcome],
            "job attempt finished: %s",
            outcome,
            exc_info=exc,
            extra=extra,
        )
        return True
