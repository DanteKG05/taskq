"""A pool of workers on one queue, with a reaper and graceful shutdown.

`WorkerPool` runs N `Worker`s in threads, each claiming and running jobs on its
own (on a rate-limited queue they take turns waiting for the next token, D028),
plus one reaper thread that calls `backend.reap()` on an interval so jobs
whose claim expired (their worker crashed, or overran the visibility timeout)
go back to the queue (D013). `run()` blocks until `stop()` is called.

On `stop()` no worker claims another job; a job already running is allowed to
finish, for up to `shutdown_timeout` seconds. Whatever is still running after
that is abandoned: its job stays RUNNING until its claim expires and `reap()`
(from another pool) requeues it. Design notes are in DECISIONS.md D017.
"""

from __future__ import annotations

import logging
import math
import random
import threading
import time
from collections.abc import Callable
from datetime import UTC, datetime, timedelta

from taskq.backend import DEFAULT_VISIBILITY_TIMEOUT, Backend
from taskq.registry import TaskRegistry
from taskq.retry import Backoff
from taskq.worker import DEFAULT_BACKOFF, AttemptObserver, Worker

logger = logging.getLogger(__name__)

#: Seconds `run()` waits for running jobs to finish after `stop()`.
DEFAULT_SHUTDOWN_TIMEOUT = 30.0

#: Worker threads in a pool unless told otherwise.
DEFAULT_WORKERS = 4

#: By default the reaper runs this many times per visibility timeout (every 30 s for the
#: default 5-minute timeout), so an expired claim waits a small fraction of the timeout.
REAPS_PER_VISIBILITY_TIMEOUT = 10


def _utc_now() -> datetime:
    return datetime.now(UTC)


class WorkerPool:
    """`workers` threads running jobs from one queue, plus a reaper thread.

    `reap_interval` is the time in seconds between `reap()` calls; the default is
    a tenth of `visibility_timeout`. The reaper is not scoped to the pool's
    queue: `reap()` requeues expired claims in every queue (D013). `visibility_timeout`
    is passed to every claim, and each worker extends the claim of the job it is
    running every `heartbeat_interval` seconds (default: a third of the timeout), so
    the timeout needs to cover only a worker that died, not the longest handler (D047).
    `max_run_time` (default None, no limit) is passed to every worker: once a handler
    has run that long its claim is no longer extended, so a handler that hangs forever
    loses its job to the reaper (D048).
    `backoff` is every worker's default retry policy and `rng` the generator they
    all draw its jitter from (D018). The workers share one generator, so a seeded
    pool's delays depend on thread timing; seed a single `Worker` for reproducibility.
    `shutdown_timeout` bounds how long `run()` waits for running jobs after
    `stop()`.

    On a rate-limited queue the workers take turns waiting for the next token,
    so the claims made while the bucket is empty do not grow with the number of
    workers (D028).

    Handlers run on several threads at once, so they must be thread-safe. The
    backend must be too (both bundled backends are, D007).

    `clock` supplies the `now` of every claim and reap (the workers' clock,
    D009). `wait` is each worker's idle wait and its wait for the next token, and
    `reap_wait` the reaper's wait between reaps; both are injectable so tests
    never sleep, and by default wait on a stop event so `stop()` ends them
    immediately.

    `observer` is every worker's attempt observer (D032). The workers share it
    and call it from their own threads, so it must be thread-safe.
    """

    def __init__(
        self,
        backend: Backend,
        registry: TaskRegistry,
        *,
        queue: str = "default",
        workers: int = DEFAULT_WORKERS,
        idle_wait: float = 0.5,
        visibility_timeout: timedelta = DEFAULT_VISIBILITY_TIMEOUT,
        heartbeat_interval: float | None = None,
        max_run_time: timedelta | None = None,
        backoff: Backoff = DEFAULT_BACKOFF,
        rng: random.Random | None = None,
        reap_interval: float | None = None,
        shutdown_timeout: float = DEFAULT_SHUTDOWN_TIMEOUT,
        clock: Callable[[], datetime] = _utc_now,
        wait: Callable[[float], object] | None = None,
        reap_wait: Callable[[float], object] | None = None,
        observer: AttemptObserver | None = None,
    ) -> None:
        if workers < 1:
            raise ValueError("workers must be >= 1")
        # Checked first: the default reap_interval is derived from it.
        if visibility_timeout <= timedelta(0):
            raise ValueError("visibility_timeout must be > 0")
        if reap_interval is None:
            reap_interval = visibility_timeout.total_seconds() / REAPS_PER_VISIBILITY_TIMEOUT
        # `not (x > 0)` rather than `x <= 0`, so NaN is rejected too. Zero would turn the
        # reaper into a busy loop of UPDATEs, and infinity overflows the wait.
        if not (0 < reap_interval < math.inf):
            raise ValueError("reap_interval must be a positive, finite number of seconds")
        if not (0 <= shutdown_timeout < math.inf):
            raise ValueError("shutdown_timeout must be a non-negative, finite number of seconds")
        self.backend = backend
        self.queue = queue
        self.reap_interval = reap_interval
        self.shutdown_timeout = shutdown_timeout
        self._clock = clock
        self._stopping = threading.Event()
        self._reap_wait = reap_wait if reap_wait is not None else self._stopping.wait
        # On a rate-limited queue, one worker at a time waits for the next token (D028).
        token_turn = threading.Lock()
        # Built here so that `stop()` before `run()` stops them too.
        self._workers = [
            Worker(
                backend,
                registry,
                queue=queue,
                idle_wait=idle_wait,
                visibility_timeout=visibility_timeout,
                heartbeat_interval=heartbeat_interval,
                max_run_time=max_run_time,
                backoff=backoff,
                rng=rng,
                clock=clock,
                wait=wait,
                token_turn=token_turn,
                observer=observer,
            )
            for _ in range(workers)
        ]
        self._lock = threading.Lock()
        self._started = False
        self._error: BaseException | None = None

    def stop(self) -> None:
        """Ask the pool to shut down: no worker claims another job, `run()` then returns.

        Safe to call from another thread, and before `run()` (the pool then
        returns without claiming anything). Not meant to be called directly from a
        signal handler: `Event.set` takes a lock the interrupted thread may hold,
        so the CLI calls it from a short-lived thread instead. A stopped pool stays
        stopped. A worker that has already claimed a job runs it to the end.
        """
        self._stopping.set()
        for worker in self._workers:
            worker.stop()

    def run(self) -> bool:
        """Run the workers and the reaper until `stop()`, then drain.

        Returns True once every thread has finished, False if running jobs were
        still going after `shutdown_timeout` (they are abandoned and stay
        RUNNING until their claims expire). If a worker or the reaper hit a
        backend error, the pool stops (running jobs still finish) and `run()`
        raises that error, so a misconfigured or disconnected pool fails
        loudly, as a single `Worker` does (D011); restarting is the process
        supervisor's job. A pool runs once.
        """
        with self._lock:
            if self._started:
                raise RuntimeError("a WorkerPool can only run once")
            self._started = True

        threads = [
            threading.Thread(
                target=self._guarded(worker.run), name=f"taskq-worker-{i}", daemon=True
            )
            for i, worker in enumerate(self._workers)
        ]
        threads.append(
            threading.Thread(
                target=self._guarded(self._reap_loop), name="taskq-reaper", daemon=True
            )
        )
        logger.info(
            "worker pool started",
            extra={"queue": self.queue, "workers": len(self._workers)},
        )
        # Daemon threads: if a handler never returns, the process can still exit
        # once run() gives up on it.
        for thread in threads:
            thread.start()

        self._stopping.wait()
        logger.info("worker pool stopping", extra={"queue": self.queue})
        deadline = time.monotonic() + self.shutdown_timeout
        for thread in threads:
            thread.join(max(0.0, deadline - time.monotonic()))
        unfinished = [t.name for t in threads if t.is_alive()]

        if unfinished:
            logger.warning(
                "worker pool gave up waiting for running jobs",
                extra={"queue": self.queue, "threads": unfinished},
            )
        if self._error is not None:
            raise self._error
        if unfinished:
            return False
        logger.info("worker pool stopped", extra={"queue": self.queue})
        return True

    def reap_once(self) -> int:
        """Requeue (or kill) every job whose claim expired; returns how many."""
        reaped = self.backend.reap(now=self._clock())
        if reaped:
            logger.info("reaped expired claims", extra={"reaped": reaped})
        return reaped

    def _reap_loop(self) -> None:
        # Reap at once on start, so jobs a crashed pool left behind do not wait
        # a whole interval.
        while not self._stopping.is_set():
            self.reap_once()
            self._reap_wait(self.reap_interval)

    def _guarded(self, target: Callable[[], None]) -> Callable[[], None]:
        """Wrap a thread's body: an escaping error stops the pool and is re-raised by `run()`."""

        def body() -> None:
            try:
                target()
            except BaseException as exc:
                with self._lock:
                    first = self._error is None
                    if first:
                        self._error = exc
                if first:
                    logger.error("worker pool thread failed; stopping", exc_info=exc)
                self.stop()

        return body
