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
