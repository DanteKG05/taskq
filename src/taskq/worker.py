"""The single-worker run loop: claim a job, run its handler, ack or fail it.

A `Worker` takes jobs from one queue of a `Backend` and runs each with the
handler its `TaskRegistry` has for the job's task name:

- the handler returns: the job is acked (SUCCEEDED);
- the handler raises an `Exception`, returns an awaitable (async handlers are
  not supported), or no handler is registered: the job is failed with a
  one-line error summary, so the backend requeues it while attempts remain
  and marks it DEAD after that. A requeued job is due again after a backoff
  delay: the task's own `Backoff` from the registry, else the worker's default
  (DECISIONS.md D018).

When nothing was claimed the loop waits `idle_wait`. When a rate limit refused,
it waits for the next token instead if that is sooner, taking turns with the
other workers of its pool (DECISIONS.md D028).

While a handler runs, a heartbeat thread keeps extending the job's claim, so a
handler may outlive the visibility timeout (DECISIONS.md D047).

Handler exceptions never escape the loop. Errors from the backend itself
(e.g. the database is unreachable) do, so a misconfigured worker stops
instead of spinning; the one exception is a job whose claim was lost while it
ran (see `Worker.run_once`). Design notes are in DECISIONS.md D011.

Each finished attempt is reported twice from one `AttemptResult`: as a log
record, and to the worker's `observer` if it has one (D032), which is where
metrics code plugs in.
"""

from __future__ import annotations

import inspect
import logging
import random
import threading
import time
import uuid
from collections.abc import Callable
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from typing import Literal

from taskq.backend import DEFAULT_VISIBILITY_TIMEOUT, Backend, ClaimLostError, ClaimResult
from taskq.heartbeat import (
    ClaimHeartbeat,
    default_heartbeat_interval,
    require_heartbeat_interval,
    require_max_run_time,
)
from taskq.job import Job, JobStatus, require_storable_queue
from taskq.registry import TaskRegistry
from taskq.retry import Backoff

logger = logging.getLogger(__name__)

Outcome = Literal["succeeded", "retrying", "dead", "claim_lost"]


@dataclass(frozen=True)
class AttemptResult:
    """How one finished attempt at a job went (D032).

    The `job attempt finished` log record carries these same fields, under these
    names, with `job_id` as a string and no `error` field when `error` is None.
    """

    job_id: uuid.UUID
    queue: str
    task: str
    #: 1 for a job's first run; the claim that started this attempt is counted.
    attempt: int
    outcome: Outcome
    #: The handler's run time only, without the claim or the ack/fail round trip.
    duration_ms: float
    #: The one-line summary of why the handler failed, or None if it did not.
    #: Set for a `claim_lost` attempt too if the handler failed.
    error: str | None


#: Called by a `Worker` with each finished attempt. It must be synchronous: its
#: return value is ignored, except that an awaitable is logged as a failure.
AttemptObserver = Callable[[AttemptResult], object]

# Log level of the one record written per job attempt, by outcome.
_OUTCOME_LEVELS: dict[Outcome, int] = {
    "succeeded": logging.INFO,
    "retrying": logging.WARNING,
    "dead": logging.ERROR,
    "claim_lost": logging.WARNING,
}


#: Retry policy for tasks that do not register their own. Delays stay short
#: (D018): it spreads out retries, it does not ride out a long outage.
DEFAULT_BACKOFF = Backoff()

#: Longest `last_error` the worker writes; longer summaries are truncated.
MAX_ERROR_LENGTH = 500


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _one_line(text: str) -> str:
    """Make `text` safe and small to store: no NUL, first line only, capped length.

    Postgres `text` cannot hold NUL or a lone surrogate (a `str` that cannot be
    encoded as UTF-8, e.g. from an undecodable filename), so an unsanitized
    message would make `fail` itself raise and take the worker down with the
    job still RUNNING. Lone surrogates are replaced by `\\udcXX`-style escapes.
    """
    text = text.encode("utf-8", "backslashreplace").decode("utf-8")
    lines = [line.strip() for line in text.replace("\x00", "").splitlines()]
    line = next((line for line in lines if line), "")
    if len(line) > MAX_ERROR_LENGTH:
        line = line[: MAX_ERROR_LENGTH - 1] + "…"
    return line


def _error_summary(exc: Exception) -> str:
    """`"<ExceptionType>: <first line of message>"`, made safe by `_one_line`."""
    try:
        message = str(exc)
    except Exception:
        # A broken __str__ must not turn into an error the loop cannot record.
        message = "<str() of the exception failed>"
    name = type(exc).__name__
    # Take the message's first non-empty line before prefixing the type, so a
    # message that starts with a newline is not reduced to just "Name:".
    message = _one_line(message)
    return _one_line(f"{name}: {message}" if message else name)


class Worker:
    """Runs jobs from one queue until `stop()` is called.

    `idle_wait` is how long to wait, in seconds, after a claim finds no job
    before trying again. Keep it short: `claim` returning None means no due job
    is available *right now*, not that the queue is empty (on Postgres, due
    jobs row-locked by another session are skipped, D009). After a job is
    processed the next claim happens at once, so a backlog drains without
    waiting. On a rate-limited queue whose bucket is empty, the worker waits
    only until the next token arrives if that is sooner than `idle_wait`, so it
    can follow the limit without a small `idle_wait`. It never sleeps longer
    than `idle_wait`, so a limit that is raised or cleared is noticed (D028).

    `token_turn` is a lock shared by workers that should take turns doing that
    waiting: only its holder sleeps until the token and claims it, and it lets
    go before running the handler. Without it every refused worker wakes for the
    same token and all but one are refused again. `WorkerPool` gives its workers
    one; a worker on its own needs none. Share a lock only between workers of
    one queue: the holder waits for that queue's token. A worker waiting for the
    lock looks at `stop()` every `min(idle_wait, 0.5)` seconds, so a stopped
    worker can take up to that long to leave.

    `visibility_timeout` is how long each claim lasts before `reap()` may take
    the job back (D013). While a handler runs, the worker extends the claim
    every `heartbeat_interval` seconds (default: a third of the timeout; it
    must be positive and shorter than the timeout), so a handler may run for
    longer than the timeout and the timeout only has to cover a dead worker
    (D047). The same thread keeps extending as long as the handler runs, so by
    default a handler that hangs forever keeps its claim forever. `max_run_time`
    (a `timedelta`, at least `visibility_timeout`; default None, no limit) stops
    the extending once a handler has run that long: its claim then runs out and
    the job may be reaped and retried like any other, while the stuck handler is
    not interrupted and its result is refused if the job has been reaped by the
    time it returns (D048). Handlers should still bound their own run time.

    `backoff` is the retry policy for a failed job whose task did not register
    its own (`TaskRegistry.register(..., backoff=)`), including a job whose task
    has no handler. `rng` draws the jitter; pass a seeded `random.Random` for
    reproducible delays (the default is the `random` module's shared generator).

    `clock` supplies the `now` of every claim (which jobs are due), the base of
    every retry delay and the time left until a rate limit's next token, and
    `wait` performs the waits. Both are injectable so tests are deterministic;
    by default `wait` waits on the worker's stop event, so `stop()` ends a wait
    immediately.

    `observer` is called once per finished attempt, after the ack or fail and
    the log record, on the thread running the job, so a slow one delays the next
    claim. An `Exception` it raises is logged and otherwise ignored. An
    `async def` function is a TypeError here; any other observer that returns an
    awaitable is logged as failed, because nothing would ever run it.
    """

    def __init__(
        self,
        backend: Backend,
        registry: TaskRegistry,
        *,
        queue: str = "default",
        idle_wait: float = 0.5,
        visibility_timeout: timedelta = DEFAULT_VISIBILITY_TIMEOUT,
        heartbeat_interval: float | None = None,
        max_run_time: timedelta | None = None,
        backoff: Backoff = DEFAULT_BACKOFF,
        rng: random.Random | None = None,
        clock: Callable[[], datetime] = _utc_now,
        wait: Callable[[float], object] | None = None,
        token_turn: threading.Lock | None = None,
        observer: AttemptObserver | None = None,
    ) -> None:
        if inspect.iscoroutinefunction(observer):
            raise TypeError("async observers are not supported; pass a regular function")
        # Refused here, once, rather than by every claim in a worker thread (D044).
        require_storable_queue(queue)
        if idle_wait <= 0:
            # Zero would turn an empty queue into a busy loop of claims.
            raise ValueError("idle_wait must be > 0")
        if visibility_timeout <= timedelta(0):
            raise ValueError("visibility_timeout must be > 0")
        if heartbeat_interval is None:
            heartbeat_interval = default_heartbeat_interval(visibility_timeout)
        require_heartbeat_interval(heartbeat_interval, visibility_timeout)
        require_max_run_time(max_run_time, visibility_timeout)
        self.backend = backend
        self.registry = registry
        self.queue = queue
        self.idle_wait = idle_wait
        self.visibility_timeout = visibility_timeout
        self.heartbeat_interval = heartbeat_interval
        self.max_run_time = max_run_time
        self.backoff = backoff
        self._rng = rng
        self._clock = clock
        self._stopping = threading.Event()
        self._wait = wait if wait is not None else self._stopping.wait
        self._token_turn = token_turn if token_turn is not None else threading.Lock()
        self._observer = observer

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
            claim = self._claim()
            if claim.next_token_at is not None:
                claim = self._claim_in_turn(claim.next_token_at)
            if claim.job is not None:
                self._execute(claim.job)
            elif claim.next_token_at is None:
                self._wait(self.idle_wait)
        logger.info("worker stopped", extra={"queue": self.queue})

    def _policy_for(self, job: Job) -> Backoff:
        """The task's own retry policy, else the worker's default (also for unknown tasks)."""
        policy = self.registry.backoff_for(job.task)
        return policy if policy is not None else self.backoff

    def _claim(self) -> ClaimResult:
        return self.backend.claim_or_next_token(
            self.queue, now=self._clock(), visibility_timeout=self.visibility_timeout
        )

    def _claim_in_turn(self, next_token_at: datetime) -> ClaimResult:
        """Hold `token_turn` and claim at each next token until the limit stops refusing.

        Returns that claim: a job to run, nothing due, or, if the worker was
        stopped first, the last refusal.
        """
        claim = ClaimResult(next_token_at=next_token_at)
        queued = not self._token_turn.acquire(blocking=False)
        if queued:
            # In slices, so that stop() is noticed while another worker has the turn.
            while not self._token_turn.acquire(timeout=min(self.idle_wait, 0.5)):
                if self._stopping.is_set():
                    return claim
        try:
            if queued and not self._stopping.is_set():
                claim = self._claim()  # the refusal from before queueing is stale
            while claim.next_token_at is not None and not self._stopping.is_set():
                self._wait(self._until(claim.next_token_at))
                if not self._stopping.is_set():
                    claim = self._claim()
        finally:
            self._token_turn.release()
        return claim

    def _until(self, next_token_at: datetime) -> float:
        """Seconds to sleep before claiming a token due at `next_token_at` (UTC)."""
        # The clock is read again, as the claim itself took some of the time. It
        # is converted to UTC so a DST change cannot skew the difference.
        until_token = (next_token_at - self._clock().astimezone(UTC)).total_seconds()
        return min(max(until_token, 0.0), self.idle_wait)

    def run_once(self) -> bool:
        """Claim one due job and run it to completion. Returns False if none was claimed.

        Exceptions from the handler are recorded with `fail`, with a `retry_at`
        from the task's backoff policy (else the worker's default), so the job
        is not claimable again before then. If `ack` or
        `fail` raises `ClaimLostError` (D013), the claim was lost while the
        handler ran (the job was reaped, or claimed again since); the result
        is logged and dropped, since the job's state now belongs to whoever
        changed it. Any other error from `ack`/`fail`, including `KeyError`
        for a job that no longer exists, propagates. `BaseException`s that are not `Exception`s
        (KeyboardInterrupt, SystemExit) propagate and leave the job RUNNING.
        """
        job = self._claim().job
        if job is None:
            return False
        self._execute(job)
        return True

    def _execute(self, job: Job) -> None:
        """Run a claimed job's handler, then ack or fail it."""
        handler = self.registry.get(job.task)
        exc: Exception | None = None
        error: str | None = None
        started = time.monotonic()
        if handler is None:
            error = _one_line(f"no handler registered for task {job.task!r}")
        else:
            try:
                # Stopped, and its thread joined, before ack/fail below, so an
                # extend never races them; also when the handler raises (D047).
                with ClaimHeartbeat(
                    self.backend,
                    job,
                    interval=self.heartbeat_interval,
                    visibility_timeout=self.visibility_timeout,
                    clock=self._clock,
                    max_run_time=self.max_run_time,
                ):
                    result = handler(job)
            except Exception as e:
                exc = e
                # The job keeps a one-line summary; the traceback goes to the log.
                error = _error_summary(e)
            else:
                if inspect.isawaitable(result):
                    # An async handler that slipped past register()'s check
                    # (e.g. a callable object): its body has not run, so
                    # acking would record work that never happened.
                    if inspect.iscoroutine(result):
                        result.close()
                    error = "handler returned an awaitable; async handlers are not supported"
        # Handler time only; the ack/fail round trip below is not included.
        duration_ms = round((time.monotonic() - started) * 1000, 3)

        outcome: Outcome
        lost_reason: str | None = None
        retry_at: datetime | None = None
        if error is not None:
            # Read the clock now, after the handler ran, so a slow handler does not
            # eat into the delay. Nothing here can lose the claim; only ack/fail can.
            retry_at = self._policy_for(job).retry_at(
                job.attempts, now=self._clock(), rng=self._rng
            )
        try:
            if error is None:
                self.backend.ack(job)
                outcome = "succeeded"
            else:
                failed = self.backend.fail(job, error, retry_at=retry_at)
                outcome = "dead" if failed.status is JobStatus.DEAD else "retrying"
        except ClaimLostError as e:
            outcome = "claim_lost"
            lost_reason = str(e)

        attempt = AttemptResult(
            job_id=job.id,
            queue=job.queue,
            task=job.task,
            attempt=job.attempts,
            outcome=outcome,
            duration_ms=duration_ms,
            error=error,
        )
        # The record's fields come from the result, so the two cannot disagree.
        extra = asdict(attempt)
        extra["job_id"] = str(attempt.job_id)
        if attempt.error is None:
            del extra["error"]
        if outcome == "retrying" and retry_at is not None:
            extra["retry_at"] = retry_at.isoformat()
        if lost_reason is not None:
            extra["claim_lost_reason"] = lost_reason
        logger.log(
            _OUTCOME_LEVELS[outcome],
            "job attempt finished: %s",
            outcome,
            exc_info=exc,
            extra=extra,
        )
        self._observe(attempt)

    def _observe(self, attempt: AttemptResult) -> None:
        if self._observer is None:
            return
        try:
            result = self._observer(attempt)
            if inspect.isawaitable(result):
                # A callable object or lambda that __init__ could not recognise.
                if inspect.iscoroutine(result):
                    result.close()
                raise TypeError("observer returned an awaitable; async observers are not supported")
        except Exception:
            # The job is already acked or failed; losing one observation must not
            # take the worker down with it.
            logger.exception(
                "attempt observer failed",
                extra={
                    "job_id": str(attempt.job_id),
                    "queue": attempt.queue,
                    "task": attempt.task,
                    "attempt": attempt.attempt,
                },
            )
