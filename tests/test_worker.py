"""Worker loop tests.

Most tests take the parametrized `backend` fixture, so the loop runs against
every backend. Idle waits are injected (`wait=`), so nothing here sleeps.
"""

from __future__ import annotations

import itertools
import logging
import random
import threading
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import pytest

from taskq import (
    AttemptResult,
    Backend,
    Backoff,
    ClaimResult,
    InMemoryBackend,
    Job,
    JobStatus,
    Outcome,
    RateLimit,
    TaskRegistry,
    Worker,
)
from taskq.backend import DEFAULT_VISIBILITY_TIMEOUT
from taskq.worker import DEFAULT_BACKOFF, MAX_ERROR_LENGTH


def _stored(backend: Backend, job_id: uuid.UUID) -> Job:
    job = backend.get(job_id)
    assert job is not None
    return job


def _worker_that_stops_when_idle(
    backend: Backend, registry: TaskRegistry, idle_wait: float = 0.5
) -> tuple[Worker, list[float]]:
    """A worker whose idle wait records its duration and stops the worker instead of waiting."""
    waits: list[float] = []

    def wait(seconds: float) -> None:
        waits.append(seconds)
        worker.stop()

    worker = Worker(backend, registry, idle_wait=idle_wait, wait=wait)
    return worker, waits


def _attempt_records(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [r for r in caplog.records if r.getMessage().startswith("job attempt finished")]


def test_run_once_acks_a_job_whose_handler_returns(backend: Backend) -> None:
    registry = TaskRegistry()
    seen: list[Job] = []
    registry.register("send_email", seen.append)
    job = backend.enqueue(Job(task="send_email", payload={"to": "a@example.com"}))

    assert Worker(backend, registry).run_once() is True

    [handled] = seen
    assert handled.id == job.id
    assert handled.payload == {"to": "a@example.com"}
    assert handled.attempts == 1
    assert _stored(backend, job.id).status is JobStatus.SUCCEEDED


def test_run_once_returns_false_when_no_job_is_due(backend: Backend) -> None:
    assert Worker(backend, TaskRegistry()).run_once() is False


def test_handler_exception_fails_the_job_with_the_exception_text(backend: Backend) -> None:
    registry = TaskRegistry()

    @registry.task("flaky")
    def flaky(job: Job) -> None:
        raise RuntimeError("image service timed out")

    job = backend.enqueue(Job(task="flaky", max_attempts=3))
    assert Worker(backend, registry).run_once() is True

    stored = _stored(backend, job.id)
    assert stored.status is JobStatus.QUEUED
    assert stored.attempts == 1
    assert stored.last_error == "RuntimeError: image service timed out"


def test_job_that_keeps_failing_goes_dead_after_its_last_attempt(backend: Backend) -> None:
    registry = TaskRegistry()
    registry.register("broken", lambda job: 1 / 0)
    job = backend.enqueue(Job(task="broken", max_attempts=2))
    # Each reading of the clock is an hour later, so the retry is due by the next claim.
    hours = itertools.count()
    start = datetime.now(UTC)
    worker = Worker(backend, registry, clock=lambda: start + timedelta(hours=next(hours)))

    assert worker.run_once() is True
    assert worker.run_once() is True
    assert worker.run_once() is False

    stored = _stored(backend, job.id)
    assert stored.status is JobStatus.DEAD
    assert stored.attempts == 2
    assert stored.last_error == "ZeroDivisionError: division by zero"


def test_unknown_task_fails_the_job(backend: Backend) -> None:
    job = backend.enqueue(Job(task="not_registered", max_attempts=1))
    assert Worker(backend, TaskRegistry()).run_once() is True

    stored = _stored(backend, job.id)
    assert stored.status is JobStatus.DEAD
    assert stored.last_error == "no handler registered for task 'not_registered'"


def test_run_drains_due_jobs_without_waiting_then_waits_when_idle(backend: Backend) -> None:
    registry = TaskRegistry()
    ran: list[str] = []

    @registry.task("ok")
    def ok(job: Job) -> None:
        ran.append(job.payload["n"])

    @registry.task("boom")
    def boom(job: Job) -> None:
        ran.append(job.payload["n"])
        raise ValueError("bad input")

    t0 = datetime.now(UTC) - timedelta(minutes=1)
    jobs = [
        backend.enqueue(Job(task="ok", payload={"n": "1"}, run_at=t0)),
        backend.enqueue(Job(task="boom", payload={"n": "2"}, run_at=t0, max_attempts=1)),
        backend.enqueue(Job(task="ok", payload={"n": "3"}, run_at=t0 + timedelta(seconds=1))),
    ]
    worker, waits = _worker_that_stops_when_idle(backend, registry, idle_wait=0.25)

    worker.run()

    # The failing handler did not stop the loop, and the only idle wait came
    # after the queue ran dry.
    assert ran == ["1", "2", "3"]
    assert waits == [0.25]
    assert [_stored(backend, j.id).status for j in jobs] == [
        JobStatus.SUCCEEDED,
        JobStatus.DEAD,
        JobStatus.SUCCEEDED,
    ]


def test_stop_during_a_job_lets_it_finish_and_claims_nothing_new(backend: Backend) -> None:
    registry = TaskRegistry()
    t0 = datetime.now(UTC) - timedelta(minutes=1)
    first = backend.enqueue(Job(task="t", run_at=t0))
    second = backend.enqueue(Job(task="t", run_at=t0 + timedelta(seconds=1)))
    worker, waits = _worker_that_stops_when_idle(backend, registry)
    registry.register("t", lambda job: worker.stop())

    worker.run()

    assert _stored(backend, first.id).status is JobStatus.SUCCEEDED
    assert _stored(backend, second.id).status is JobStatus.QUEUED
    assert waits == []


def test_stop_before_run_claims_nothing(backend: Backend) -> None:
    job = backend.enqueue(Job(task="t"))
    registry = TaskRegistry()
    registry.register("t", lambda job: None)
    worker = Worker(backend, registry)

    worker.stop()
    worker.run()

    assert _stored(backend, job.id).status is JobStatus.QUEUED


def test_stop_ends_the_default_idle_wait() -> None:
    claimed_once = threading.Event()

    class SignallingBackend(InMemoryBackend):
        def claim_or_next_token(
            self,
            queue: str = "default",
            now: datetime | None = None,
            *,
            visibility_timeout: timedelta = DEFAULT_VISIBILITY_TIMEOUT,
        ) -> ClaimResult:
            claimed_once.set()
            return super().claim_or_next_token(queue, now, visibility_timeout=visibility_timeout)

    # An hour-long idle wait: if stop() did not interrupt it, join() would time out.
    worker = Worker(SignallingBackend(), TaskRegistry(), idle_wait=3600)
    thread = threading.Thread(target=worker.run, daemon=True)
    thread.start()
    assert claimed_once.wait(timeout=10)

    worker.stop()
    thread.join(timeout=10)
    assert not thread.is_alive()


def test_the_clock_decides_which_jobs_are_due(backend: Backend) -> None:
    t0 = datetime(2030, 1, 1, tzinfo=UTC)
    job = backend.enqueue(Job(task="t", run_at=t0 + timedelta(seconds=10)))
    registry = TaskRegistry()
    registry.register("t", lambda job: None)
    now = t0

    worker = Worker(backend, registry, clock=lambda: now)
    assert worker.run_once() is False

    now = t0 + timedelta(seconds=10)
    assert worker.run_once() is True
    assert _stored(backend, job.id).status is JobStatus.SUCCEEDED


def test_claims_last_for_the_workers_visibility_timeout(backend: Backend) -> None:
    t0 = datetime(2030, 1, 1, tzinfo=UTC)
    job = backend.enqueue(Job(task="t", run_at=t0))
    registry = TaskRegistry()
    locked_until: list[datetime | None] = []
    registry.register("t", lambda job: locked_until.append(_stored(backend, job.id).locked_until))

    worker = Worker(backend, registry, visibility_timeout=timedelta(minutes=2), clock=lambda: t0)
    assert worker.run_once() is True

    assert locked_until == [t0 + timedelta(minutes=2)]
    assert _stored(backend, job.id).status is JobStatus.SUCCEEDED


def test_worker_only_claims_from_its_queue(backend: Backend) -> None:
    registry = TaskRegistry()
    registry.register("t", lambda job: None)
    other = backend.enqueue(Job(task="t", queue="emails"))

    assert Worker(backend, registry, queue="images").run_once() is False
    assert Worker(backend, registry, queue="emails").run_once() is True
    assert _stored(backend, other.id).status is JobStatus.SUCCEEDED


@pytest.mark.parametrize("handler_raises", [False, True])
def test_a_lost_claim_is_logged_not_raised(
    backend: Backend, handler_raises: bool, caplog: pytest.LogCaptureFixture
) -> None:
    # Stand-in for a job finished by someone else while its handler ran (the
    # reaper requeuing a slow job, D013): the worker's own ack/fail then raises
    # ClaimLostError.
    registry = TaskRegistry()

    @registry.task("t")
    def finished_elsewhere(job: Job) -> None:
        backend.ack(job)
        if handler_raises:
            raise RuntimeError("too late")

    job = backend.enqueue(Job(task="t"))
    caplog.set_level(logging.INFO, logger="taskq.worker")

    assert Worker(backend, registry).run_once() is True

    assert _stored(backend, job.id).status is JobStatus.SUCCEEDED
    [record] = _attempt_records(caplog)
    assert record.levelno == logging.WARNING
    assert record.__dict__["outcome"] == "claim_lost"
    assert "not running" in record.__dict__["claim_lost_reason"]


@pytest.mark.parametrize("error", [KeyError("no such job"), ValueError("not a lost claim")])
def test_only_claim_lost_error_counts_as_a_lost_claim(error: Exception) -> None:
    # A KeyError (no such job) or a bare ValueError (say, a UnicodeEncodeError
    # from the database driver) is a real backend error, not a lost claim: it
    # must not be logged as claim_lost and dropped.
    class BrokenBackend(InMemoryBackend):
        def ack(self, job: Job) -> None:
            raise error

    backend = BrokenBackend()
    registry = TaskRegistry()
    registry.register("t", lambda job: None)
    backend.enqueue(Job(task="t"))

    with pytest.raises(type(error)):
        Worker(backend, registry).run_once()


@pytest.mark.parametrize("op", ["claim", "ack", "fail"])
def test_other_backend_errors_escape_the_loop(op: str) -> None:
    # A worker that cannot reach its database should stop, not log forever (D011).
    class UnreachableBackend(InMemoryBackend):
        def claim_or_next_token(
            self,
            queue: str = "default",
            now: datetime | None = None,
            *,
            visibility_timeout: timedelta = DEFAULT_VISIBILITY_TIMEOUT,
        ) -> ClaimResult:
            if op == "claim":
                raise ConnectionError("database unreachable")
            return super().claim_or_next_token(queue, now, visibility_timeout=visibility_timeout)

        def ack(self, job: Job) -> None:
            raise ConnectionError("database unreachable")

        def fail(self, job: Job, error: str, *, retry_at: datetime | None = None) -> Job:
            raise ConnectionError("database unreachable")

    backend = UnreachableBackend()
    registry = TaskRegistry()
    registry.register("ack", lambda job: None)
    registry.register("fail", lambda job: 1 / 0)
    backend.enqueue(Job(task="fail" if op == "fail" else "ack"))
    worker, _ = _worker_that_stops_when_idle(backend, registry)

    with pytest.raises(ConnectionError):
        worker.run()


@pytest.mark.parametrize(
    ("message", "stored"),
    [
        # Postgres text cannot hold NUL: storing it raw would make fail() raise.
        ("bad byte \x00 here", "ValueError: bad byte  here"),
        ("first line\nsecond line\n  third", "ValueError: first line"),
        (
            "\n\n  second line is the first non-empty one\nthird",
            "ValueError: second line is the first non-empty one",
        ),
        ("", "ValueError"),
        # A lone surrogate (e.g. an undecodable filename) cannot be encoded as
        # UTF-8; psycopg would raise UnicodeEncodeError, a ValueError.
        ("cannot parse /tmp/bad\udcff.txt", "ValueError: cannot parse /tmp/bad\\udcff.txt"),
        ("x" * 2000, ("ValueError: " + "x" * 2000)[: MAX_ERROR_LENGTH - 1] + "…"),
    ],
    ids=["nul", "multi-line", "leading-newline", "empty", "surrogate", "long"],
)
def test_the_stored_error_is_one_safe_capped_line(
    backend: Backend, message: str, stored: str
) -> None:
    registry = TaskRegistry()

    @registry.task("t")
    def raises(job: Job) -> None:
        raise ValueError(message)

    job = backend.enqueue(Job(task="t"))
    assert Worker(backend, registry).run_once() is True

    stored_job = _stored(backend, job.id)
    assert stored_job.status is JobStatus.QUEUED
    assert stored_job.last_error == stored
    assert len(stored) <= MAX_ERROR_LENGTH


def test_an_exception_whose_str_raises_is_still_recorded(backend: Backend) -> None:
    class Unprintable(Exception):
        def __str__(self) -> str:
            raise RuntimeError("no str for you")

    registry = TaskRegistry()

    @registry.task("t")
    def raises(job: Job) -> None:
        raise Unprintable

    job = backend.enqueue(Job(task="t"))
    assert Worker(backend, registry).run_once() is True

    stored = _stored(backend, job.id)
    assert stored.status is JobStatus.QUEUED
    assert stored.last_error == "Unprintable: <str() of the exception failed>"


@pytest.mark.filterwarnings("error::RuntimeWarning")
def test_a_handler_that_returns_an_awaitable_fails_the_job(backend: Backend) -> None:
    # register() rejects `async def` functions, but a callable object can still
    # hand back a coroutine. Its body never ran, so the job must not be acked.
    ran: list[str] = []

    class AsyncCallable:
        async def __call__(self, job: Job) -> None:
            ran.append("body")

    registry = TaskRegistry()
    registry.register("t", AsyncCallable())
    job = backend.enqueue(Job(task="t"))

    assert Worker(backend, registry).run_once() is True

    stored = _stored(backend, job.id)
    assert ran == []
    assert stored.status is JobStatus.QUEUED
    assert stored.last_error == "handler returned an awaitable; async handlers are not supported"


def test_keyboard_interrupt_in_a_handler_propagates(backend: Backend) -> None:
    registry = TaskRegistry()

    @registry.task("t")
    def interrupted(job: Job) -> None:
        raise KeyboardInterrupt

    job = backend.enqueue(Job(task="t"))
    with pytest.raises(KeyboardInterrupt):
        Worker(backend, registry).run_once()
    # Left for the visibility timeout (M3) to recover, not recorded as a failure.
    assert _stored(backend, job.id).status is JobStatus.RUNNING


@pytest.mark.parametrize(
    ("task", "max_attempts", "outcome", "level"),
    [
        ("ok", 3, "succeeded", logging.INFO),
        ("boom", 3, "retrying", logging.WARNING),
        ("boom", 1, "dead", logging.ERROR),
        ("missing", 3, "retrying", logging.WARNING),
    ],
)
def test_each_attempt_logs_one_structured_record(
    backend: Backend,
    caplog: pytest.LogCaptureFixture,
    task: str,
    max_attempts: int,
    outcome: str,
    level: int,
) -> None:
    registry = TaskRegistry()
    registry.register("ok", lambda job: None)

    @registry.task("boom")
    def boom(job: Job) -> None:
        raise ValueError("bad input")

    job = backend.enqueue(Job(task=task, queue="q1", max_attempts=max_attempts))
    caplog.set_level(logging.DEBUG, logger="taskq.worker")

    Worker(backend, registry, queue="q1").run_once()

    [record] = _attempt_records(caplog)
    fields = record.__dict__
    assert record.levelno == level
    assert fields["job_id"] == str(job.id)
    assert fields["queue"] == "q1"
    assert fields["task"] == task
    assert fields["attempt"] == 1
    assert fields["outcome"] == outcome
    assert isinstance(fields["duration_ms"], float)
    # Only a requeued job has a time it is next due.
    if outcome == "retrying":
        assert datetime.fromisoformat(fields["retry_at"]) == _stored(backend, job.id).run_at
    else:
        assert "retry_at" not in fields
    if task == "ok":
        assert "error" not in fields
        assert record.exc_info is None
    elif task == "boom":
        assert fields["error"] == "ValueError: bad input"
        assert record.exc_info is not None and isinstance(record.exc_info[1], ValueError)
    else:
        assert fields["error"] == "no handler registered for task 'missing'"
        assert record.exc_info is None


# --- attempt observer (D032) ------------------------------------------------------


@pytest.mark.parametrize(
    ("task", "max_attempts", "outcome", "status", "error"),
    [
        ("ok", 3, "succeeded", JobStatus.SUCCEEDED, None),
        ("boom", 3, "retrying", JobStatus.QUEUED, "ValueError: bad input"),
        ("boom", 1, "dead", JobStatus.DEAD, "ValueError: bad input"),
        # No handler: an error with no exception behind it.
        ("missing", 3, "retrying", JobStatus.QUEUED, "no handler registered for task 'missing'"),
        # The handler acks its own job, so the worker's ack or fail finds the claim gone.
        ("lost", 3, "claim_lost", JobStatus.SUCCEEDED, None),
        ("lost_and_boom", 3, "claim_lost", JobStatus.SUCCEEDED, "ValueError: bad input"),
    ],
)
def test_the_observer_gets_each_attempt_with_the_log_records_fields(
    backend: Backend,
    caplog: pytest.LogCaptureFixture,
    task: str,
    max_attempts: int,
    outcome: Outcome,
    status: JobStatus,
    error: str | None,
) -> None:
    registry = TaskRegistry()
    registry.register("ok", lambda job: None)
    registry.register("lost", backend.ack)

    @registry.task("boom")
    def boom(job: Job) -> None:
        raise ValueError("bad input")

    @registry.task("lost_and_boom")
    def lost_and_boom(job: Job) -> None:
        backend.ack(job)
        raise ValueError("bad input")

    job = backend.enqueue(Job(task=task, queue="q1", max_attempts=max_attempts))
    caplog.set_level(logging.DEBUG, logger="taskq.worker")
    seen: list[tuple[AttemptResult, JobStatus]] = []
    worker = Worker(
        backend,
        registry,
        queue="q1",
        observer=lambda attempt: seen.append((attempt, _stored(backend, attempt.job_id).status)),
    )

    assert worker.run_once() is True

    [(attempt, status_when_observed)] = seen
    assert attempt == AttemptResult(
        job_id=job.id,
        queue="q1",
        task=task,
        attempt=1,
        outcome=outcome,
        duration_ms=attempt.duration_ms,
        error=error,
    )
    assert attempt.duration_ms >= 0
    # Called after the ack or fail, so the job is already where it will stay.
    assert status_when_observed is status
    [record] = _attempt_records(caplog)
    fields = record.__dict__
    assert fields["job_id"] == str(attempt.job_id)
    for name in ("queue", "task", "attempt", "outcome", "duration_ms"):
        assert fields[name] == getattr(attempt, name)
    assert fields.get("error") == error


def test_an_observer_that_raises_is_logged_and_changes_nothing(
    backend: Backend, caplog: pytest.LogCaptureFixture
) -> None:
    registry = TaskRegistry()
    registry.register("ok", lambda job: None)
    registry.register("boom", lambda job: 1 / 0)
    due = datetime.now(UTC) - timedelta(minutes=1)
    ok = backend.enqueue(Job(task="ok", run_at=due))
    boom = backend.enqueue(Job(task="boom", run_at=due + timedelta(seconds=1), max_attempts=1))
    observed: list[uuid.UUID] = []

    def observer(attempt: AttemptResult) -> None:
        observed.append(attempt.job_id)
        raise RuntimeError("metrics are down")

    waits: list[float] = []

    def wait(seconds: float) -> None:
        waits.append(seconds)
        worker.stop()

    worker = Worker(backend, registry, wait=wait, observer=observer)

    worker.run()

    # The loop went on past the first failure, to the second job and then idle.
    assert observed == [ok.id, boom.id]
    assert len(waits) == 1
    assert _stored(backend, ok.id).status is JobStatus.SUCCEEDED
    assert _stored(backend, ok.id).last_error is None
    assert _stored(backend, boom.id).status is JobStatus.DEAD
    assert _stored(backend, boom.id).last_error == "ZeroDivisionError: division by zero"
    failures = [r for r in caplog.records if r.getMessage() == "attempt observer failed"]
    assert [r.__dict__["job_id"] for r in failures] == [str(ok.id), str(boom.id)]
    assert all(r.levelno == logging.ERROR for r in failures)
    assert all(r.exc_info is not None and r.exc_info[0] is RuntimeError for r in failures)


def test_the_observer_is_not_called_without_a_finished_attempt() -> None:
    class UnreachableBackend(InMemoryBackend):
        def ack(self, job: Job) -> None:
            raise ConnectionError("database unreachable")

    backend = UnreachableBackend()

    def interrupted(job: Job) -> None:
        raise KeyboardInterrupt

    registry = TaskRegistry()
    registry.register("t", lambda job: None)
    registry.register("interrupted", interrupted)
    seen: list[AttemptResult] = []
    worker = Worker(backend, registry, observer=seen.append)

    assert worker.run_once() is False  # nothing to claim
    backend.enqueue(Job(task="t"))
    with pytest.raises(ConnectionError):
        worker.run_once()
    backend.enqueue(Job(task="interrupted"))
    with pytest.raises(KeyboardInterrupt):
        worker.run_once()

    assert seen == []


def test_keyboard_interrupt_in_the_observer_propagates(backend: Backend) -> None:
    def observer(attempt: AttemptResult) -> None:
        raise KeyboardInterrupt

    registry = TaskRegistry()
    registry.register("t", lambda job: None)
    job = backend.enqueue(Job(task="t"))

    with pytest.raises(KeyboardInterrupt):
        Worker(backend, registry, observer=observer).run_once()

    assert _stored(backend, job.id).status is JobStatus.SUCCEEDED


@pytest.mark.parametrize("queue", ["a\x00b", "\udcff"], ids=["nul", "lone-surrogate"])
def test_a_queue_name_postgres_cannot_store_is_refused_at_construction(queue: str) -> None:
    """Otherwise the first claim in the worker's thread raises it (D044)."""
    with pytest.raises(ValueError, match="queue must"):
        Worker(InMemoryBackend(), TaskRegistry(), queue=queue)


def test_an_async_observer_is_refused() -> None:
    async def observer(attempt: AttemptResult) -> None:
        pass

    with pytest.raises(TypeError, match="async observers"):
        Worker(InMemoryBackend(), TaskRegistry(), observer=observer)


@pytest.mark.filterwarnings("error::RuntimeWarning")
@pytest.mark.parametrize("shape", ["callable object", "lambda"])
def test_an_observer_that_returns_an_awaitable_is_logged_as_failed(
    backend: Backend, caplog: pytest.LogCaptureFixture, shape: str
) -> None:
    ran: list[str] = []

    async def record(attempt: AttemptResult) -> None:
        ran.append("body")

    class AsyncCallable:
        async def __call__(self, attempt: AttemptResult) -> None:
            ran.append("body")

    # Neither is a coroutine function, so the constructor cannot refuse them.
    observer = AsyncCallable() if shape == "callable object" else lambda attempt: record(attempt)
    registry = TaskRegistry()
    registry.register("t", lambda job: None)
    job = backend.enqueue(Job(task="t"))

    assert Worker(backend, registry, observer=observer).run_once() is True

    assert ran == []
    assert _stored(backend, job.id).status is JobStatus.SUCCEEDED
    [failure] = [r for r in caplog.records if r.getMessage() == "attempt observer failed"]
    assert failure.__dict__["job_id"] == str(job.id)
    assert failure.exc_info is not None and isinstance(failure.exc_info[1], TypeError)


@pytest.mark.parametrize("visibility_timeout", [timedelta(0), timedelta(seconds=-1)])
def test_visibility_timeout_must_be_positive(visibility_timeout: timedelta) -> None:
    with pytest.raises(ValueError, match="visibility_timeout"):
        Worker(InMemoryBackend(), TaskRegistry(), visibility_timeout=visibility_timeout)


@pytest.mark.parametrize("idle_wait", [0, -1])
def test_idle_wait_must_be_positive(idle_wait: float) -> None:
    with pytest.raises(ValueError, match="idle_wait"):
        Worker(InMemoryBackend(), TaskRegistry(), idle_wait=idle_wait)


# --- retry backoff (D018) ---------------------------------------------------------


class _Clock:
    """A settable clock for the worker's `now`."""

    def __init__(self, now: datetime) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now


def _failing_registry(**task_backoffs: Backoff) -> TaskRegistry:
    """A registry with one always-failing task per keyword, using that backoff."""
    registry = TaskRegistry()
    for name, backoff in task_backoffs.items():
        registry.register(name, lambda job: 1 / 0, backoff=backoff)
    return registry


def test_a_failed_job_is_claimed_again_only_once_its_delay_has_passed(backend: Backend) -> None:
    now = datetime.now(UTC)
    clock = _Clock(now)
    seed = 7
    expected_delay = DEFAULT_BACKOFF.delay(1, rng=random.Random(seed))
    assert expected_delay > timedelta(0)  # otherwise this test proves nothing
    registry = _failing_registry(flaky=DEFAULT_BACKOFF)
    job = backend.enqueue(Job(task="flaky", max_attempts=3, run_at=now - timedelta(minutes=1)))
    worker = Worker(backend, registry, rng=random.Random(seed), clock=clock)

    assert worker.run_once() is True

    stored = _stored(backend, job.id)
    assert stored.status is JobStatus.QUEUED
    assert stored.run_at == now + expected_delay
    clock.now = stored.run_at - timedelta(microseconds=1)
    assert worker.run_once() is False
    clock.now = stored.run_at
    assert worker.run_once() is True
    assert _stored(backend, job.id).attempts == 2


def test_the_delay_grows_with_the_attempt_number(backend: Backend) -> None:
    # With the jitter pinned to its maximum (randint returns the upper bound),
    # the delay after attempt n is the ceiling: base * 2 ** (n - 1).
    class MaxRandom(random.Random):
        def randint(self, a: int, b: int) -> int:
            return b

    now = datetime.now(UTC)
    clock = _Clock(now)
    policy = Backoff(base=timedelta(seconds=10), cap=timedelta(hours=1))
    registry = _failing_registry(flaky=policy)
    job = backend.enqueue(Job(task="flaky", max_attempts=4, run_at=now - timedelta(minutes=1)))
    worker = Worker(backend, registry, rng=MaxRandom(), clock=clock)

    delays = []
    for _ in range(3):
        assert worker.run_once() is True
        due = _stored(backend, job.id).run_at
        delays.append(due - clock.now)
        clock.now = due

    assert delays == [timedelta(seconds=10), timedelta(seconds=20), timedelta(seconds=40)]


def test_each_task_uses_its_own_policy(backend: Backend) -> None:
    now = datetime.now(UTC)
    quick = Backoff(base=timedelta(seconds=1), cap=timedelta(seconds=1))
    slow = Backoff(base=timedelta(hours=1), cap=timedelta(hours=1))
    registry = _failing_registry(quick=quick, slow=slow)
    due = now - timedelta(minutes=1)
    quick_job = backend.enqueue(Job(task="quick", run_at=due))
    slow_job = backend.enqueue(Job(task="slow", run_at=due + timedelta(seconds=1)))
    seed = 11
    # The worker draws one delay per failure, in claim order.
    expected = random.Random(seed)
    quick_delay = quick.delay(1, rng=expected)
    slow_delay = slow.delay(1, rng=expected)
    assert slow_delay > quick.cap  # the two policies must be distinguishable here

    worker = Worker(backend, registry, rng=random.Random(seed), clock=_Clock(now))
    assert worker.run_once() is True
    assert worker.run_once() is True

    assert _stored(backend, quick_job.id).run_at == now + quick_delay
    assert _stored(backend, slow_job.id).run_at == now + slow_delay


def test_a_task_without_a_policy_uses_the_workers_default(backend: Backend) -> None:
    now = datetime.now(UTC)
    default = Backoff(base=timedelta(minutes=5), cap=timedelta(minutes=5))
    registry = TaskRegistry()
    registry.register("plain", lambda job: 1 / 0)  # no backoff= given
    plain = backend.enqueue(Job(task="plain", run_at=now - timedelta(minutes=1)))
    seed = 3
    expected = default.delay(1, rng=random.Random(seed))

    worker = Worker(backend, registry, backoff=default, rng=random.Random(seed), clock=_Clock(now))
    assert worker.run_once() is True

    assert _stored(backend, plain.id).run_at == now + expected


def test_a_task_policy_wins_over_the_workers_default(backend: Backend) -> None:
    now = datetime.now(UTC)
    own = Backoff(base=timedelta(seconds=2), cap=timedelta(seconds=2))
    registry = _failing_registry(mine=own)
    mine = backend.enqueue(Job(task="mine", run_at=now - timedelta(minutes=1)))
    worker = Worker(
        backend,
        registry,
        backoff=Backoff(base=timedelta(hours=1), cap=timedelta(hours=1)),
        clock=_Clock(now),
    )

    assert worker.run_once() is True

    assert _stored(backend, mine.id).run_at <= now + timedelta(seconds=2)


def test_a_job_with_no_handler_is_retried_with_the_workers_default(backend: Backend) -> None:
    now = datetime.now(UTC)
    default = Backoff(base=timedelta(minutes=5), cap=timedelta(minutes=5))
    job = backend.enqueue(Job(task="not_registered", run_at=now - timedelta(minutes=1)))
    seed = 5
    expected = default.delay(1, rng=random.Random(seed))
    assert expected > DEFAULT_BACKOFF.ceiling(1)  # the library default could not produce this

    worker = Worker(
        backend, TaskRegistry(), backoff=default, rng=random.Random(seed), clock=_Clock(now)
    )
    assert worker.run_once() is True

    stored = _stored(backend, job.id)
    assert stored.last_error == "no handler registered for task 'not_registered'"
    assert stored.run_at == now + expected


def test_a_job_that_goes_dead_keeps_its_run_at(backend: Backend) -> None:
    now = datetime.now(UTC)
    run_at = now - timedelta(minutes=1)
    registry = _failing_registry(flaky=Backoff(base=timedelta(hours=1), cap=timedelta(hours=1)))
    job = backend.enqueue(Job(task="flaky", max_attempts=1, run_at=run_at))

    assert Worker(backend, registry, clock=_Clock(now)).run_once() is True

    stored = _stored(backend, job.id)
    assert stored.status is JobStatus.DEAD
    assert stored.run_at == run_at


def test_a_job_that_succeeds_is_not_delayed(backend: Backend) -> None:
    now = datetime.now(UTC)
    run_at = now - timedelta(minutes=1)
    registry = TaskRegistry()
    registry.register("ok", lambda job: None, backoff=Backoff())
    job = backend.enqueue(Job(task="ok", run_at=run_at))

    assert Worker(backend, registry, clock=_Clock(now)).run_once() is True

    assert _stored(backend, job.id).run_at == run_at


def test_the_default_policy_only_spreads_retries_out() -> None:
    # D018: the default (Backoff(): 1 s base, 10 min cap) is not tuned to ride out
    # outages. With the default max_attempts=3 a job is dead within 3 s.
    policy = Worker(InMemoryBackend(), TaskRegistry()).backoff
    waits = Job(task="t").max_attempts - 1
    assert sum((policy.ceiling(n) for n in range(1, waits + 1)), timedelta(0)) <= timedelta(
        seconds=3
    )


def test_the_delay_is_measured_from_when_the_attempt_ends(backend: Backend) -> None:
    now = datetime.now(UTC)
    clock = _Clock(now)
    seed = 7
    expected_delay = DEFAULT_BACKOFF.delay(1, rng=random.Random(seed))
    registry = TaskRegistry()

    def slow_failure(job: Job) -> None:
        clock.now += timedelta(minutes=5)  # the handler takes five minutes, then fails
        raise RuntimeError("down")

    registry.register("slow", slow_failure)
    job = backend.enqueue(Job(task="slow", run_at=now - timedelta(minutes=1)))

    assert Worker(backend, registry, rng=random.Random(seed), clock=clock).run_once() is True

    assert _stored(backend, job.id).run_at == now + timedelta(minutes=5) + expected_delay


# --- rate limits (D028) -----------------------------------------------------------

_T0 = datetime(2030, 1, 1, 12, 0, 0, tzinfo=UTC)


class _VirtualTime:
    """A clock that only moves when the worker waits (or a test moves it)."""

    def __init__(self, stop_after: int | None = None) -> None:
        self.now = _T0
        self.waits: list[float] = []
        self.worker: Worker | None = None
        self.stop_after = stop_after

    def clock(self) -> datetime:
        return self.now

    def wait(self, seconds: float) -> None:
        self.waits.append(seconds)
        self.now += timedelta(seconds=seconds)
        # The cap of 200 makes a regression fail instead of spinning.
        if len(self.waits) == self.stop_after or len(self.waits) > 200:
            assert self.worker is not None
            self.worker.stop()

    def run_jobs(self, backend: Backend, count: int) -> list[float]:
        """Run a worker until `count` jobs have run; when each ran, in seconds after _T0."""
        ran: list[float] = []
        registry = TaskRegistry()

        def handle(job: Job) -> None:
            ran.append((self.now - _T0).total_seconds())
            if len(ran) == count:
                assert self.worker is not None
                self.worker.stop()

        registry.register("t", handle)
        self.worker = Worker(backend, registry, clock=self.clock, wait=self.wait)
        self.worker.run()
        return ran


def test_a_worker_keeps_up_with_a_rate_limit_at_the_default_idle_wait(backend: Backend) -> None:
    backend.set_rate_limit("default", RateLimit(rate=10, burst=1), now=_T0)
    for _ in range(30):
        backend.enqueue(Job(task="t", run_at=_T0))
    time = _VirtualTime()

    ran = time.run_jobs(backend, 30)

    # One job at once from the full bucket, then one every 100 ms. Waiting
    # idle_wait (0.5 s) after each refusal would take 14.5 s instead of 2.9 s.
    assert ran == pytest.approx([i / 10 for i in range(30)], abs=0.001)


def test_a_wait_for_a_slow_limit_is_capped_at_idle_wait(backend: Backend) -> None:
    # A token every 1.25 s: the worker looks again every idle_wait, so a raised or
    # cleared limit is noticed, and the last wait ends when the token arrives.
    backend.set_rate_limit("default", RateLimit(rate=0.8, burst=1), now=_T0)
    for _ in range(2):
        backend.enqueue(Job(task="t", run_at=_T0))
    time = _VirtualTime()

    ran = time.run_jobs(backend, 2)

    assert ran == pytest.approx([0, 1.25], abs=0.001)
    assert time.waits == pytest.approx([0.5, 0.5, 0.25], abs=0.001)


def test_an_empty_limited_queue_is_polled_at_idle_wait_once_a_token_is_back(
    backend: Backend,
) -> None:
    backend.set_rate_limit("default", RateLimit(rate=10, burst=1), now=_T0)
    backend.enqueue(Job(task="t", run_at=_T0))
    time = _VirtualTime(stop_after=3)
    registry = TaskRegistry()
    registry.register("t", lambda job: None)
    worker = Worker(backend, registry, clock=time.clock, wait=time.wait)
    time.worker = worker
    assert worker.run_once() is True  # empties the bucket, and the queue

    worker.run()

    # One short wait for the token, then the usual idle polling: no busy loop.
    assert time.waits == pytest.approx([0.1, 0.5, 0.5], abs=0.001)


def test_a_token_that_arrived_during_the_claim_is_taken_without_waiting() -> None:
    time = _VirtualTime()

    class SlowRefusal(InMemoryBackend):
        def claim_or_next_token(
            self,
            queue: str = "default",
            now: datetime | None = None,
            *,
            visibility_timeout: timedelta = DEFAULT_VISIBILITY_TIMEOUT,
        ) -> ClaimResult:
            result = super().claim_or_next_token(queue, now, visibility_timeout=visibility_timeout)
            if result.job is None:
                time.now += timedelta(seconds=0.2)  # the round trip outlasts the token
            return result

    backend = SlowRefusal()
    backend.set_rate_limit("default", RateLimit(rate=10, burst=1), now=_T0)
    for _ in range(2):
        backend.enqueue(Job(task="t", run_at=_T0))

    ran = time.run_jobs(backend, 2)

    assert time.waits == [0.0]
    assert ran == pytest.approx([0, 0.2], abs=0.001)


class _ObservedLock:
    """A lock that says when a caller has found it taken."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.found_taken = threading.Semaphore(0)

    def acquire(self, blocking: bool = True, timeout: float = -1) -> bool:
        acquired = self._lock.acquire(blocking, timeout)
        if not blocking and not acquired:
            self.found_taken.release()
        return acquired

    def release(self) -> None:
        self._lock.release()


def test_workers_queued_for_the_turn_claim_afresh_when_the_limit_is_lifted(
    backend: Backend,
) -> None:
    # One job goes out on the full bucket, one worker waits for the next token
    # and two queue behind it. Lifting the limit must start them all, without
    # the queued ones first sleeping on what they were told before they queued.
    backend.set_rate_limit("default", RateLimit(rate=0.001, burst=1), now=_T0)
    for _ in range(4):
        backend.enqueue(Job(task="t", run_at=_T0))
    turn = _ObservedLock()
    lifted = threading.Event()
    waits: list[float] = []
    waits_when_all_started: list[float] = []
    all_started = threading.Event()

    def wait(seconds: float) -> None:
        waits.append(seconds)
        assert lifted.wait(10)

    def snapshot() -> None:
        waits_when_all_started.extend(waits)
        all_started.set()

    meeting = threading.Barrier(4, action=snapshot, timeout=10)
    registry = TaskRegistry()
    registry.register("t", lambda job: meeting.wait())
    workers = [
        Worker(
            backend,
            registry,
            clock=lambda: _T0,
            wait=wait,
            token_turn=cast(threading.Lock, turn),
        )
        for _ in range(4)
    ]
    threads = [threading.Thread(target=w.run, daemon=True) for w in workers]
    for thread in threads:
        thread.start()
    for _ in range(2):
        assert turn.found_taken.acquire(timeout=10)

    backend.set_rate_limit("default", None, now=_T0)
    lifted.set()

    assert all_started.wait(10)
    for w in workers:
        w.stop()
    for thread in threads:
        thread.join(10)
        assert not thread.is_alive()
    assert waits_when_all_started == [0.5]


def test_the_turn_is_released_when_a_claim_raises_while_holding_it() -> None:
    backend = InMemoryBackend()
    backend.set_rate_limit("default", RateLimit(rate=0.001, burst=1), now=_T0)
    backend.enqueue(Job(task="t", run_at=_T0))
    assert backend.claim(now=_T0) is not None  # the bucket is now empty
    claims = 0

    class _FailsOnTheSecondClaim:
        def __getattr__(self, name: str) -> object:
            return getattr(backend, name)

        def claim_or_next_token(self, *args: Any, **kwargs: Any) -> ClaimResult:
            nonlocal claims
            claims += 1
            if claims == 2:  # the claim made once the worker holds the turn
                raise RuntimeError("database went away")
            return backend.claim_or_next_token(*args, **kwargs)

    turn = threading.Lock()
    worker = Worker(
        cast(Backend, _FailsOnTheSecondClaim()),
        TaskRegistry(),
        clock=lambda: _T0,
        wait=lambda seconds: None,
        token_turn=turn,
    )

    with pytest.raises(RuntimeError, match="database went away"):
        worker.run()

    assert claims == 2
    assert turn.acquire(blocking=False)  # not left locked for the next worker


def test_stop_ends_a_wait_for_a_turn_that_another_worker_holds() -> None:
    backend = InMemoryBackend()
    backend.set_rate_limit("default", RateLimit(rate=0.001, burst=1), now=_T0)
    backend.enqueue(Job(task="t", run_at=_T0))
    assert backend.claim(now=_T0) is not None  # the bucket is now empty
    turn = threading.Lock()
    turn.acquire()  # held by someone else throughout
    asked = threading.Event()
    worker = Worker(
        backend,
        TaskRegistry(),
        clock=lambda: asked.set() or _T0,
        idle_wait=0.01,
        token_turn=turn,
    )
    thread = threading.Thread(target=worker.run, daemon=True)
    thread.start()
    assert asked.wait(10)

    worker.stop()
    thread.join(10)

    assert not thread.is_alive()
