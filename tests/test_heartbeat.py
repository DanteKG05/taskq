"""Claim heartbeats: `ClaimHeartbeat`, and a worker's handler that outlives the timeout (D047).

Nothing here sleeps to wait for a heartbeat. Tests that need one to happen use a
backend wrapper that counts calls to `extend_claim` and lets the test wait on
that count with a deadline (so a regression fails instead of hanging), and the
thread's interval is a millisecond so the wait is short. What each beat does is
tested directly through `ClaimHeartbeat.beat()` with an injected clock.
"""

from __future__ import annotations

import logging
import threading
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import pytest
from thread_utils import join_taskq_threads

from taskq import Backend, ClaimLostError, InMemoryBackend, Job, JobStatus, TaskRegistry, Worker
from taskq.backend import CLAIM_EXPIRED_ERROR, DEFAULT_VISIBILITY_TIMEOUT
from taskq.heartbeat import (
    HEARTBEATS_PER_VISIBILITY_TIMEOUT,
    ClaimHeartbeat,
    default_heartbeat_interval,
)

T0 = datetime(2030, 1, 1, tzinfo=UTC)
MINUTE = timedelta(minutes=1)
LIMIT = timedelta(minutes=5)
# Long enough that a worker test fails rather than hangs, short enough not to matter.
DEADLINE = 10.0


class RecordingBackend:
    """Forwards to a real backend and records, and can interfere with, `extend_claim`.

    `extends` counts calls that finished, whether they returned or raised.
    `calls` lists the order of `extend` (when it finished), `ack` and `fail` (when
    they started), so a test can see that no heartbeat came after the job was
    finished.
    """

    def __init__(self, inner: Backend) -> None:
        self._inner = inner
        self._cv = threading.Condition()
        self.extends = 0
        self.lost = 0
        self.calls: list[str] = []
        #: Run in the heartbeat's thread before each extend, to change the world under it.
        self.before_extend: Any = None
        #: Raised by every extend instead of calling the backend, if set.
        self.extend_error: BaseException | None = None

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    def extend_claim(self, job: Job, **kwargs: Any) -> Job:
        try:
            if self.before_extend is not None:
                self.before_extend()
            if self.extend_error is not None:
                raise self.extend_error
            return self._inner.extend_claim(job, **kwargs)
        except ClaimLostError:
            with self._cv:
                self.lost += 1
            raise
        finally:
            with self._cv:
                self.extends += 1
                self.calls.append("extend")
                self._cv.notify_all()

    def ack(self, job: Job) -> None:
        with self._cv:
            self.calls.append("ack")
        self._inner.ack(job)

    def fail(self, job: Job, error: str, **kwargs: Any) -> Job:
        with self._cv:
            self.calls.append("fail")
        return self._inner.fail(job, error, **kwargs)

    def wait_for_extends(self, n: int) -> None:
        with self._cv:
            assert self._cv.wait_for(lambda: self.extends >= n, timeout=DEADLINE), self.extends

    def wait_for_lost(self) -> None:
        with self._cv:
            assert self._cv.wait_for(lambda: self.lost >= 1, timeout=DEADLINE)


def _claimed(backend: Backend, *, timeout: timedelta = MINUTE, **fields: Any) -> Job:
    backend.enqueue(Job(task="t", run_at=T0, **fields))
    claimed = backend.claim(now=T0, visibility_timeout=timeout)
    assert claimed is not None
    return claimed


def _heartbeat(
    backend: Backend,
    job: Job,
    *,
    now: datetime = T0,
    interval: float = 20.0,
    timeout: timedelta = MINUTE,
) -> ClaimHeartbeat:
    return ClaimHeartbeat(
        backend, job, interval=interval, visibility_timeout=timeout, clock=lambda: now
    )


def _limited(
    backend: Backend,
    job: Job,
    now: list[datetime],
    *,
    interval: float = 20.0,
    limit: timedelta | None = LIMIT,
) -> ClaimHeartbeat:
    """A heartbeat whose clock is `now[0]`, so a test can move time by assigning to it."""
    return ClaimHeartbeat(
        backend,
        job,
        interval=interval,
        visibility_timeout=MINUTE,
        clock=lambda: now[0],
        max_run_time=limit,
    )


def _heartbeat_threads() -> list[threading.Thread]:
    return [t for t in threading.enumerate() if t.name.startswith("taskq-heartbeat")]


# --- one beat ---------------------------------------------------------------------


def test_a_beat_extends_the_claim_from_the_clock(backend: Backend) -> None:
    claimed = _claimed(backend)
    beat = _heartbeat(backend, claimed, now=T0 + timedelta(seconds=30))

    assert beat.beat() is True

    stored = backend.get(claimed.id)
    assert stored is not None
    assert stored.locked_until == T0 + timedelta(seconds=90)
    assert not beat.claim_lost


@pytest.mark.parametrize("reason", ["reaped", "claimed_again", "finished"])
def test_a_beat_on_a_claim_that_is_gone_reports_it_and_logs_once(
    backend: Backend, reason: str, caplog: pytest.LogCaptureFixture
) -> None:
    claimed = _claimed(backend, max_attempts=3)
    if reason == "finished":
        backend.ack(claimed)
    else:
        assert backend.reap(now=T0 + timedelta(hours=1)) == 1
        if reason == "claimed_again":
            assert backend.claim(now=T0 + timedelta(hours=1)) is not None
    before = backend.get(claimed.id)
    beat = _heartbeat(backend, claimed, now=T0 + timedelta(hours=1))

    with caplog.at_level(logging.WARNING, logger="taskq.heartbeat"):
        assert beat.beat() is False

    assert beat.claim_lost
    assert backend.get(claimed.id) == before
    [record] = [r for r in caplog.records if r.name == "taskq.heartbeat"]
    assert record.levelno == logging.WARNING
    fields = {k: getattr(record, k) for k in ("job_id", "queue", "task", "attempt")}
    assert fields == {
        "job_id": str(claimed.id),
        "queue": "default",
        "task": "t",
        "attempt": 1,
    }


def test_a_beat_on_a_job_that_no_longer_exists_ends_the_heartbeat() -> None:
    ghost = Job(task="t", status=JobStatus.RUNNING, attempts=1)
    beat = _heartbeat(InMemoryBackend(), ghost)
    assert beat.beat() is False
    assert beat.claim_lost


def test_a_beat_that_cannot_reach_the_backend_is_logged_and_tried_again(
    caplog: pytest.LogCaptureFixture,
) -> None:
    inner = InMemoryBackend()
    claimed = _claimed(inner)
    backend = RecordingBackend(inner)
    backend.extend_error = ConnectionError("database unreachable")
    beat = _heartbeat(cast(Backend, backend), claimed)

    with caplog.at_level(logging.ERROR, logger="taskq.heartbeat"):
        assert beat.beat() is True

    assert not beat.claim_lost
    [record] = caplog.records
    assert record.getMessage() == "could not extend the claim; will try again"
    assert record.exc_info is not None and record.exc_info[0] is ConnectionError


def test_a_clock_that_raises_is_treated_like_an_unreachable_backend(
    caplog: pytest.LogCaptureFixture,
) -> None:
    def broken_clock() -> datetime:
        raise RuntimeError("clock failed")

    backend = InMemoryBackend()
    claimed = _claimed(backend)
    beat = ClaimHeartbeat(
        backend, claimed, interval=20, visibility_timeout=MINUTE, clock=broken_clock
    )
    with caplog.at_level(logging.ERROR, logger="taskq.heartbeat"):
        assert beat.beat() is True
    assert len(caplog.records) == 1


# --- the thread ---------------------------------------------------------------------


def test_the_thread_beats_until_the_block_ends_and_then_no_more(backend: Backend) -> None:
    claimed = _claimed(backend)
    recording = RecordingBackend(backend)
    beat = _heartbeat(
        cast(Backend, recording), claimed, now=T0 + timedelta(seconds=30), interval=0.001
    )

    with beat:
        recording.wait_for_extends(3)
        assert len(_heartbeat_threads()) == 1
    finished = recording.extends

    # __exit__ joined the thread: nothing is left to beat, and no beat is in flight.
    assert _heartbeat_threads() == []
    assert recording.extends == finished
    stored = backend.get(claimed.id)
    assert stored is not None and stored.locked_until == T0 + timedelta(seconds=90)


def test_the_thread_stops_itself_once_the_claim_is_lost(backend: Backend) -> None:
    claimed = _claimed(backend, max_attempts=3)
    assert backend.reap(now=T0 + timedelta(hours=1)) == 1
    recording = RecordingBackend(backend)
    beat = _heartbeat(
        cast(Backend, recording), claimed, now=T0 + timedelta(hours=1), interval=0.001
    )

    with beat:
        recording.wait_for_lost()
        # Still inside the block: the thread must end on its own, not because of __exit__.
        join_taskq_threads(DEADLINE)
        assert _heartbeat_threads() == []
    assert recording.extends == 1
    assert beat.claim_lost


def test_leaving_the_block_with_an_exception_stops_the_thread(backend: Backend) -> None:
    claimed = _claimed(backend)
    recording = RecordingBackend(backend)
    beat = _heartbeat(cast(Backend, recording), claimed, interval=0.001)

    with pytest.raises(SystemExit), beat:
        recording.wait_for_extends(1)
        raise SystemExit(3)

    assert _heartbeat_threads() == []


@pytest.mark.parametrize("interval", [0, -1, float("nan"), float("inf"), 60, 61, 3600], ids=str)
def test_the_interval_must_be_shorter_than_the_timeout(interval: float) -> None:
    claimed = Job(task="t", status=JobStatus.RUNNING)
    with pytest.raises(ValueError, match="heartbeat_interval"):
        _heartbeat(InMemoryBackend(), claimed, interval=interval, timeout=MINUTE)


def test_the_default_interval_is_a_fraction_of_the_timeout() -> None:
    assert HEARTBEATS_PER_VISIBILITY_TIMEOUT >= 2  # one missed beat must not lose the claim
    assert (
        default_heartbeat_interval(timedelta(seconds=90)) == 90 / HEARTBEATS_PER_VISIBILITY_TIMEOUT
    )
    assert (
        default_heartbeat_interval(DEFAULT_VISIBILITY_TIMEOUT)
        < DEFAULT_VISIBILITY_TIMEOUT.total_seconds()
    )


# --- in a worker ----------------------------------------------------------------------


def _worker(backend: RecordingBackend, registry: TaskRegistry, clock: Any = None) -> Worker:
    return Worker(
        cast(Backend, backend),
        registry,
        visibility_timeout=MINUTE,
        heartbeat_interval=0.001,
        clock=clock or (lambda: T0),
    )


def test_a_handler_that_outlives_the_visibility_timeout_keeps_its_job(backend: Backend) -> None:
    # The claim was made at T0 for a minute. The handler runs "until" T0 + 50 s,
    # and the reaper looks at T0 + 70 s. Without heartbeats that reap would take
    # the job from under the running handler; with them the claim moved on.
    recording = RecordingBackend(backend)
    now = [T0]
    reaped: list[int] = []
    registry = TaskRegistry()

    @registry.task("long")
    def long(job: Job) -> None:
        now[0] = T0 + timedelta(seconds=50)
        # An extend that started before the clock moved may be in flight; the next one is not.
        recording.wait_for_extends(recording.extends + 2)
        reaped.append(backend.reap(now=T0 + timedelta(seconds=70)))

    job = backend.enqueue(Job(task="long", run_at=T0))
    assert _worker(recording, registry, clock=lambda: now[0]).run_once() is True

    assert reaped == [0]
    stored = backend.get(job.id)
    assert stored is not None
    assert (stored.status, stored.attempts, stored.last_error) == (JobStatus.SUCCEEDED, 1, None)
    # The job was finished once, after the last beat: no heartbeat raced the ack.
    assert recording.calls[-1] == "ack" and recording.calls.count("ack") == 1
    assert _heartbeat_threads() == []


def test_a_handler_that_fails_stops_the_heartbeat_before_the_job_is_failed(
    backend: Backend,
) -> None:
    recording = RecordingBackend(backend)
    registry = TaskRegistry()

    @registry.task("long")
    def long(job: Job) -> None:
        recording.wait_for_extends(2)
        raise RuntimeError("gave up")

    job = backend.enqueue(Job(task="long", run_at=T0, max_attempts=1))
    assert _worker(recording, registry).run_once() is True

    stored = backend.get(job.id)
    assert stored is not None
    assert (stored.status, stored.last_error) == (JobStatus.DEAD, "RuntimeError: gave up")
    assert recording.calls[-1] == "fail"
    assert _heartbeat_threads() == []


def test_a_handler_that_exits_the_process_leaves_no_heartbeat_behind(backend: Backend) -> None:
    # SystemExit is not contained by the worker (D011): the job stays RUNNING for the
    # reaper, so nothing must keep extending its claim.
    recording = RecordingBackend(backend)
    registry = TaskRegistry()

    @registry.task("long")
    def long(job: Job) -> None:
        recording.wait_for_extends(1)
        raise SystemExit(1)

    job = backend.enqueue(Job(task="long", run_at=T0))
    with pytest.raises(SystemExit):
        _worker(recording, registry).run_once()

    assert _heartbeat_threads() == []
    stored = backend.get(job.id)
    assert stored is not None and stored.status is JobStatus.RUNNING
    assert backend.reap(now=T0 + timedelta(hours=1)) == 1  # the claim does run out


def test_a_claim_lost_while_the_handler_runs_is_logged_and_its_result_refused(
    backend: Backend, caplog: pytest.LogCaptureFixture
) -> None:
    recording = RecordingBackend(backend)
    # The reaper takes the claim just before the heartbeat's first extend (as if the
    # heartbeats could not get through for a whole timeout).
    recording.before_extend = lambda: backend.reap(now=T0 + timedelta(hours=1))
    registry = TaskRegistry()
    ran_to_the_end: list[bool] = []

    @registry.task("long")
    def long(job: Job) -> None:
        recording.wait_for_lost()
        ran_to_the_end.append(True)  # the handler is not interrupted

    job = backend.enqueue(Job(task="long", run_at=T0, max_attempts=3))
    caplog.set_level(logging.INFO)
    assert _worker(recording, registry).run_once() is True

    assert ran_to_the_end == [True]
    stored = backend.get(job.id)
    assert stored is not None
    # The reap's result stands; the worker's ack was refused.
    assert (stored.status, stored.last_error) == (JobStatus.QUEUED, CLAIM_EXPIRED_ERROR)
    messages = {r.getMessage().split(":")[0]: r for r in caplog.records}
    assert (
        messages["claim lost while the handler was running; its result will be refused"].levelno
        == logging.WARNING
    )
    assert messages["job attempt finished"].__dict__["outcome"] == "claim_lost"


def test_a_backend_that_cannot_be_reached_for_a_heartbeat_does_not_stop_the_handler(
    caplog: pytest.LogCaptureFixture,
) -> None:
    inner = InMemoryBackend()
    recording = RecordingBackend(inner)
    recording.extend_error = ConnectionError("database unreachable")
    registry = TaskRegistry()

    @registry.task("long")
    def long(job: Job) -> None:
        recording.wait_for_extends(3)  # kept trying, beat after beat

    job = inner.enqueue(Job(task="long", run_at=T0))
    caplog.set_level(logging.ERROR, logger="taskq.heartbeat")
    assert _worker(recording, registry).run_once() is True

    stored = inner.get(job.id)
    assert stored is not None and stored.status is JobStatus.SUCCEEDED
    assert len([r for r in caplog.records if r.name == "taskq.heartbeat"]) >= 3


def test_no_heartbeat_starts_for_a_job_without_a_handler() -> None:
    backend = RecordingBackend(InMemoryBackend())
    job = Job(task="nobody_handles_this", run_at=T0, max_attempts=1)
    backend.enqueue(job)

    assert _worker(backend, TaskRegistry()).run_once() is True

    assert backend.extends == 0
    assert _heartbeat_threads() == []


# --- a limit on how long a claim is extended (D048) --------------------------------------


def test_a_beat_before_the_limit_extends_the_claim(backend: Backend) -> None:
    claimed = _claimed(backend)
    now = [T0]
    # A long interval, so the thread does not beat on its own during the test.
    with _limited(backend, claimed, now) as beat:
        now[0] = T0 + LIMIT - timedelta(seconds=1)
        assert beat.beat() is True

    assert not beat.run_time_exceeded
    stored = backend.get(claimed.id)
    assert stored is not None
    assert stored.locked_until == T0 + LIMIT - timedelta(seconds=1) + MINUTE


def test_a_beat_at_the_limit_does_not_extend_and_logs_once(
    backend: Backend, caplog: pytest.LogCaptureFixture
) -> None:
    claimed = _claimed(backend, max_attempts=3)
    now = [T0]
    with _limited(backend, claimed, now) as beat:
        now[0] = T0 + LIMIT
        before = backend.get(claimed.id)
        with caplog.at_level(logging.WARNING, logger="taskq.heartbeat"):
            assert beat.beat() is False

    assert beat.run_time_exceeded
    assert not beat.claim_lost
    assert backend.get(claimed.id) == before  # not extended
    [record] = [r for r in caplog.records if r.name == "taskq.heartbeat"]
    assert record.levelno == logging.WARNING
    assert "max_run_time (300.0 seconds)" in record.getMessage()
    fields = {k: getattr(record, k) for k in ("job_id", "queue", "task", "attempt")}
    assert fields == {
        "job_id": str(claimed.id),
        "queue": "default",
        "task": "t",
        "attempt": 1,
    }
    # The claim runs out like any other and the job is reaped.
    assert backend.reap(now=T0 + LIMIT + MINUTE) == 1
    stored = backend.get(claimed.id)
    assert stored is not None
    assert (stored.status, stored.last_error) == (JobStatus.QUEUED, CLAIM_EXPIRED_ERROR)


def test_without_a_limit_a_beat_extends_however_long_the_handler_has_run(
    backend: Backend,
) -> None:
    claimed = _claimed(backend)
    now = [T0]
    with _limited(backend, claimed, now, limit=None) as beat:
        now[0] = T0 + timedelta(days=30)
        assert beat.beat() is True
    assert not beat.run_time_exceeded


def test_the_limit_is_counted_from_when_the_block_is_entered(backend: Backend) -> None:
    # The claim was made at T0 but the handler starts ten minutes later (a slow start,
    # or a clock that was set): the limit counts the handler's time.
    claimed = _claimed(backend)
    now = [T0 + timedelta(minutes=10)]
    with _limited(backend, claimed, now) as beat:
        now[0] = T0 + timedelta(minutes=14)
        assert beat.beat() is True
        now[0] = T0 + timedelta(minutes=15)
        assert beat.beat() is False


@pytest.mark.parametrize("limit", [timedelta(seconds=1e12), timedelta.max], ids=["1e12s", "max"])
def test_a_limit_too_large_for_a_datetime_is_no_limit(backend: Backend, limit: timedelta) -> None:
    # `T0 + limit` overflows `datetime`; the limit can never be reached, and entering the
    # block must not raise (a Worker would run that as a failure of a handler that never ran).
    claimed = _claimed(backend)
    now = [T0]
    with _limited(backend, claimed, now, limit=limit) as beat:
        now[0] = T0 + timedelta(days=3650)
        assert beat.beat() is True
    assert not beat.run_time_exceeded


def test_a_worker_runs_a_handler_under_a_limit_too_large_for_a_datetime(
    backend: Backend,
) -> None:
    registry = TaskRegistry()
    ran: list[bool] = []
    registry.register("t", lambda job: ran.append(True))
    job = backend.enqueue(Job(task="t", run_at=T0))
    worker = Worker(backend, registry, max_run_time=timedelta(seconds=1e12), clock=lambda: T0)

    assert worker.run_once() is True

    assert ran == [True]
    stored = backend.get(job.id)
    assert stored is not None and stored.status is JobStatus.SUCCEEDED


def test_the_thread_ends_itself_at_the_limit_and_the_claim_is_not_extended_again(
    backend: Backend,
) -> None:
    claimed = _claimed(backend)
    recording = RecordingBackend(backend)
    now = [T0]
    with _limited(cast(Backend, recording), claimed, now, interval=0.001) as beat:
        recording.wait_for_extends(2)
        now[0] = T0 + LIMIT
        # Still inside the block: the thread must end on its own, not because of __exit__.
        join_taskq_threads(DEADLINE)
        assert _heartbeat_threads() == []
        stopped_at = recording.extends
        last = backend.get(claimed.id)
    assert beat.run_time_exceeded
    assert recording.extends == stopped_at
    assert backend.get(claimed.id) == last


@pytest.mark.parametrize("limit", [MINUTE - timedelta(seconds=1), timedelta(0), -MINUTE])
def test_the_limit_must_be_at_least_the_visibility_timeout(limit: timedelta) -> None:
    claimed = Job(task="t", status=JobStatus.RUNNING)
    with pytest.raises(ValueError, match="max_run_time"):
        _limited(InMemoryBackend(), claimed, [T0], limit=limit)


def test_a_limit_equal_to_the_visibility_timeout_is_allowed() -> None:
    claimed = Job(task="t", status=JobStatus.RUNNING)
    _limited(InMemoryBackend(), claimed, [T0], limit=MINUTE)


def test_a_handler_that_runs_past_the_limit_loses_its_job_to_the_reaper(
    backend: Backend, caplog: pytest.LogCaptureFixture
) -> None:
    # A handler that hangs: the heartbeat extends while it is within the limit and
    # stops at the limit, the claim runs out, and the reaper takes the job back. The
    # handler is not interrupted and its result is refused.
    recording = RecordingBackend(backend)
    now = [T0]
    registry = TaskRegistry()
    reaped: list[int] = []
    ran_to_the_end: list[bool] = []

    @registry.task("hang")
    def hang(job: Job) -> None:
        now[0] = T0 + timedelta(minutes=4)
        # An extend that started before the clock moved may be in flight; the next one is not.
        recording.wait_for_extends(recording.extends + 2)
        now[0] = T0 + LIMIT
        join_taskq_threads(DEADLINE)  # the heartbeat has ended itself
        # The last extend ran at T0 + 4 min, so the claim lasts until T0 + 5 min.
        reaped.append(backend.reap(now=T0 + LIMIT + timedelta(seconds=1)))
        ran_to_the_end.append(True)

    job = backend.enqueue(Job(task="hang", run_at=T0, max_attempts=3))
    worker = Worker(
        cast(Backend, recording),
        registry,
        visibility_timeout=MINUTE,
        heartbeat_interval=0.001,
        max_run_time=LIMIT,
        clock=lambda: now[0],
    )
    caplog.set_level(logging.INFO)
    assert worker.run_once() is True

    assert reaped == [1]
    assert ran_to_the_end == [True]
    stored = backend.get(job.id)
    assert stored is not None
    assert (stored.status, stored.last_error) == (JobStatus.QUEUED, CLAIM_EXPIRED_ERROR)
    messages = {r.getMessage().split(":")[0]: r for r in caplog.records}
    assert messages["job attempt finished"].__dict__["outcome"] == "claim_lost"
    [limit_record] = [
        r
        for r in caplog.records
        if r.name == "taskq.heartbeat" and "max_run_time" in r.getMessage()
    ]
    assert limit_record.levelno == logging.WARNING
    assert _heartbeat_threads() == []


def test_a_worker_has_no_limit_unless_told_otherwise() -> None:
    assert Worker(InMemoryBackend(), TaskRegistry()).max_run_time is None
    limited = Worker(InMemoryBackend(), TaskRegistry(), max_run_time=timedelta(hours=1))
    assert limited.max_run_time == timedelta(hours=1)


@pytest.mark.parametrize("limit", [timedelta(0), -MINUTE, timedelta(minutes=4, seconds=59)])
def test_a_worker_refuses_a_limit_the_claim_would_outlast(limit: timedelta) -> None:
    with pytest.raises(ValueError, match="max_run_time"):
        Worker(InMemoryBackend(), TaskRegistry(), max_run_time=limit)  # default timeout: 5 min


def test_a_handler_that_returns_after_the_limit_but_before_the_reap_still_succeeds(
    backend: Backend,
) -> None:
    # The limit only stops the extending. A claim that has not been reaped is still
    # current, so a handler that finishes in that window acks normally.
    now = [T0]
    registry = TaskRegistry()

    @registry.task("slow")
    def slow(job: Job) -> None:
        now[0] = T0 + LIMIT
        join_taskq_threads(DEADLINE)  # the heartbeat has ended itself at the limit

    job = backend.enqueue(Job(task="slow", run_at=T0))
    worker = Worker(
        backend,
        registry,
        visibility_timeout=MINUTE,
        heartbeat_interval=0.001,
        max_run_time=LIMIT,
        clock=lambda: now[0],
    )
    assert worker.run_once() is True

    stored = backend.get(job.id)
    assert stored is not None and stored.status is JobStatus.SUCCEEDED


# --- worker settings ---------------------------------------------------------------------


def test_a_worker_beats_three_times_per_timeout_unless_told_otherwise() -> None:
    worker = Worker(InMemoryBackend(), TaskRegistry(), visibility_timeout=timedelta(seconds=90))
    assert worker.heartbeat_interval == 30.0
    assert Worker(InMemoryBackend(), TaskRegistry()).heartbeat_interval == (
        DEFAULT_VISIBILITY_TIMEOUT.total_seconds() / HEARTBEATS_PER_VISIBILITY_TIMEOUT
    )
    chosen = Worker(InMemoryBackend(), TaskRegistry(), heartbeat_interval=7.5)
    assert chosen.heartbeat_interval == 7.5


@pytest.mark.parametrize("interval", [0, -1, float("nan"), float("inf"), 120, 300])
def test_a_worker_refuses_an_interval_that_would_lose_the_claim(interval: float) -> None:
    with pytest.raises(ValueError, match="heartbeat_interval"):
        Worker(
            InMemoryBackend(),
            TaskRegistry(),
            visibility_timeout=timedelta(minutes=2),
            heartbeat_interval=interval,
        )
