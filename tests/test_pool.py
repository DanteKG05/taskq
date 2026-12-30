"""`WorkerPool`: concurrent workers, graceful shutdown and the reaper.

Handlers synchronize with the test through events and barriers, and the
reaper's clock and waits are injected, so nothing here relies on sleeping.
Every wait a test makes has a timeout, so a regression fails instead of hanging.
"""

from __future__ import annotations

import random
import threading
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import pytest
from thread_utils import join_taskq_threads

from taskq import (
    AttemptResult,
    Backend,
    Backoff,
    ClaimResult,
    InMemoryBackend,
    Job,
    JobStatus,
    RateLimit,
    TaskRegistry,
    Worker,
    WorkerPool,
)
from taskq import pool as pool_module
from taskq.backend import CLAIM_EXPIRED_ERROR, DEFAULT_VISIBILITY_TIMEOUT

TIMEOUT = 10.0


def _stored(backend: Backend, job_id: uuid.UUID) -> Job:
    job = backend.get(job_id)
    assert job is not None
    return job


class _Running:
    """`pool.run()` on a background thread, with its result or error."""

    def __init__(self, pool: WorkerPool) -> None:
        self.pool = pool
        self.result: bool | None = None
        self.error: BaseException | None = None
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self) -> None:
        try:
            self.result = self.pool.run()
        except BaseException as exc:
            self.error = exc

    def finish(self) -> bool:
        """Wait for `run()` to return and give its result, or raise its error."""
        self._thread.join(TIMEOUT)
        assert not self._thread.is_alive(), "WorkerPool.run() did not return"
        if self.error is not None:
            raise self.error
        assert self.result is not None
        return self.result

    def stop(self) -> bool:
        self.pool.stop()
        return self.finish()


def _join_pool_threads() -> None:
    """Wait for threads a pool abandoned, so they cannot touch the database later."""
    for thread in join_taskq_threads(TIMEOUT):
        assert not thread.is_alive()


# --- concurrency ---


def test_workers_run_jobs_concurrently(backend: Backend) -> None:
    n = 3
    # Each handler waits for the other n - 1, so the barrier only opens if all n
    # workers are inside a handler at the same time.
    meeting = threading.Barrier(n, timeout=TIMEOUT)
    met = threading.Semaphore(0)
    registry = TaskRegistry()

    @registry.task("meet")
    def meet(job: Job) -> None:
        meeting.wait()
        met.release()

    jobs = [backend.enqueue(Job(task="meet")) for _ in range(n)]
    running = _Running(WorkerPool(backend, registry, workers=n))
    for _ in range(n):
        assert met.acquire(timeout=TIMEOUT), "the workers never ran jobs at the same time"

    assert running.stop() is True
    assert all(_stored(backend, job.id).status is JobStatus.SUCCEEDED for job in jobs)


def test_a_backlog_is_shared_between_workers_and_each_job_runs_once(backend: Backend) -> None:
    registry = TaskRegistry()
    lock = threading.Lock()
    seen: list[uuid.UUID] = []
    all_seen = threading.Event()
    total = 40

    @registry.task("count")
    def count(job: Job) -> None:
        with lock:
            seen.append(job.id)
            if len(seen) == total:
                all_seen.set()

    jobs = [backend.enqueue(Job(task="count")) for _ in range(total)]
    running = _Running(WorkerPool(backend, registry, workers=4))
    assert all_seen.wait(TIMEOUT)

    assert running.stop() is True
    assert sorted(seen) == sorted(job.id for job in jobs)
    assert all(_stored(backend, job.id).status is JobStatus.SUCCEEDED for job in jobs)


def test_the_pools_observer_gets_every_workers_attempts(backend: Backend) -> None:
    n = 3
    # The barrier makes every worker run one of the jobs.
    meeting = threading.Barrier(n, timeout=TIMEOUT)
    registry = TaskRegistry()
    registry.register("meet", lambda job: meeting.wait())
    lock = threading.Lock()
    seen: list[tuple[str, uuid.UUID]] = []
    all_seen = threading.Event()

    def observer(attempt: AttemptResult) -> None:
        with lock:
            seen.append((threading.current_thread().name, attempt.job_id))
            if len(seen) == n:
                all_seen.set()

    jobs = [backend.enqueue(Job(task="meet")) for _ in range(n)]
    running = _Running(WorkerPool(backend, registry, workers=n, observer=observer))
    assert all_seen.wait(TIMEOUT)

    assert running.stop() is True
    assert sorted(job_id for _, job_id in seen) == sorted(job.id for job in jobs)
    assert len({thread for thread, _ in seen}) == n


# --- graceful shutdown ---


def test_stop_lets_jobs_in_flight_finish_and_claims_nothing_new(backend: Backend) -> None:
    registry = TaskRegistry()
    started = threading.Semaphore(0)
    release = threading.Event()
    finished: list[uuid.UUID] = []

    @registry.task("slow")
    def slow(job: Job) -> None:
        started.release()
        assert release.wait(TIMEOUT)
        finished.append(job.id)

    jobs = [backend.enqueue(Job(task="slow")) for _ in range(5)]
    pool = WorkerPool(backend, registry, workers=2)
    running = _Running(pool)
    for _ in range(2):
        assert started.acquire(timeout=TIMEOUT)

    # Both workers are inside a handler: signal shutdown, then let them go.
    pool.stop()
    release.set()
    assert running.finish() is True

    by_status = {job.id: _stored(backend, job.id) for job in jobs}
    done = [j for j in by_status.values() if j.status is JobStatus.SUCCEEDED]
    untouched = [j for j in by_status.values() if j.status is JobStatus.QUEUED]
    assert sorted(j.id for j in done) == sorted(finished)
    assert len(done) == 2
    assert len(untouched) == 3
    assert all(j.attempts == 0 for j in untouched)


def test_stop_before_run_claims_nothing(backend: Backend) -> None:
    registry = TaskRegistry()
    registry.register("t", lambda job: pytest.fail("a job was claimed after stop()"))
    job = backend.enqueue(Job(task="t"))
    pool = WorkerPool(backend, registry, workers=2)

    pool.stop()

    assert pool.run() is True
    assert _stored(backend, job.id).attempts == 0


def test_run_gives_up_on_jobs_still_running_after_the_shutdown_timeout(backend: Backend) -> None:
    registry = TaskRegistry()
    started = threading.Event()
    release = threading.Event()

    @registry.task("stuck")
    def stuck(job: Job) -> None:
        started.set()
        release.wait(TIMEOUT)

    job = backend.enqueue(Job(task="stuck"))
    running = _Running(WorkerPool(backend, registry, workers=1, shutdown_timeout=0.05))
    assert started.wait(TIMEOUT)

    try:
        # The handler cannot return before `release`, so the timeout always expires.
        assert running.stop() is False
        assert _stored(backend, job.id).status is JobStatus.RUNNING
    finally:
        release.set()
        _join_pool_threads()


def test_a_pool_runs_only_once(backend: Backend) -> None:
    pool = WorkerPool(backend, TaskRegistry(), workers=1)
    pool.stop()
    assert pool.run() is True

    with pytest.raises(RuntimeError, match="only run once"):
        pool.run()


# --- errors from the backend ---


class _FailingReap(InMemoryBackend):
    def reap(self, now: datetime | None = None) -> int:
        raise RuntimeError("database is down")


class _FailingClaim(InMemoryBackend):
    def claim_or_next_token(  # type: ignore[override]
        self, *args: object, **kwargs: object
    ) -> ClaimResult:
        raise RuntimeError("database is down")


@pytest.mark.parametrize("backend_class", [_FailingReap, _FailingClaim])
def test_a_backend_error_in_a_thread_stops_the_pool_and_is_raised_by_run(
    backend_class: type[InMemoryBackend],
) -> None:
    running = _Running(WorkerPool(backend_class(), TaskRegistry(), workers=2))

    with pytest.raises(RuntimeError, match="database is down"):
        running.finish()
    _join_pool_threads()


def test_a_handler_raising_system_exit_stops_the_pool_and_is_raised_by_run() -> None:
    backend = InMemoryBackend()
    registry = TaskRegistry()

    @registry.task("quit")
    def quit_(job: Job) -> None:
        raise SystemExit(3)

    job = backend.enqueue(Job(task="quit"))
    running = _Running(WorkerPool(backend, registry, workers=2))

    with pytest.raises(SystemExit) as exc_info:
        running.finish()
    assert exc_info.value.code == 3
    # Like KeyboardInterrupt in D011, it leaves the job RUNNING for the reaper.
    assert _stored(backend, job.id).status is JobStatus.RUNNING
    _join_pool_threads()


def test_a_backend_error_still_lets_jobs_in_flight_finish() -> None:
    class ClaimFailsOnSecondCall(InMemoryBackend):
        def __init__(self) -> None:
            super().__init__()
            self.claims = 0
            self._claims_lock = threading.Lock()

        def claim_or_next_token(  # type: ignore[override]
            self, *args: object, **kwargs: object
        ) -> ClaimResult:
            with self._claims_lock:
                self.claims += 1
                if self.claims == 2:
                    raise RuntimeError("database is down")
            return super().claim_or_next_token(*args, **kwargs)  # type: ignore[arg-type]

    backend = ClaimFailsOnSecondCall()
    registry = TaskRegistry()
    started = threading.Event()
    release = threading.Event()

    @registry.task("slow")
    def slow(job: Job) -> None:
        started.set()
        assert release.wait(TIMEOUT)

    job = backend.enqueue(Job(task="slow"))
    pool = WorkerPool(backend, registry, workers=2)
    running = _Running(pool)
    assert started.wait(TIMEOUT)

    # The worker whose claim failed has stopped the pool; the other is still in
    # its handler, and its job must be finished, not abandoned.
    release.set()
    with pytest.raises(RuntimeError, match="database is down"):
        running.finish()
    assert _stored(backend, job.id).status is JobStatus.SUCCEEDED


# --- the reaper ---


def test_the_reaper_runs_every_reap_interval_on_the_injected_clock() -> None:
    reap_times: list[datetime] = []

    class RecordingBackend(InMemoryBackend):
        def reap(self, now: datetime | None = None) -> int:
            assert now is not None
            reap_times.append(now)
            return super().reap(now)

    backend = RecordingBackend()
    # A job another pool claimed, which expires 60 s after `start`. The pool
    # serves a different queue, so only the reaper touches it.
    backend.enqueue(Job(task="t", queue="elsewhere", max_attempts=3))
    start = datetime.now(UTC)
    now = start
    waits: list[float] = []
    claimed = backend.claim("elsewhere", now=start, visibility_timeout=timedelta(seconds=60))
    assert claimed is not None

    def reap_wait(seconds: float) -> None:
        nonlocal now
        waits.append(seconds)
        now += timedelta(seconds=seconds)  # time passes instead of the wait
        if len(waits) == 3:
            pool.stop()

    pool = WorkerPool(
        backend,
        TaskRegistry(),
        queue="idle",
        workers=1,
        reap_interval=30,
        clock=lambda: now,
        reap_wait=reap_wait,
    )

    assert pool.run() is True

    # A reap at once on start, then one per interval; the claim (locked until
    # start + 60 s) is only reaped by the third, at the instant it expires.
    assert waits == [30, 30, 30]
    assert reap_times == [start, start + timedelta(seconds=30), start + timedelta(seconds=60)]
    reaped = _stored(backend, claimed.id)
    assert reaped.status is JobStatus.QUEUED
    assert reaped.last_error == CLAIM_EXPIRED_ERROR


def test_by_default_the_reaper_runs_well_within_the_visibility_timeout() -> None:
    pool = WorkerPool(InMemoryBackend(), TaskRegistry())
    assert pool.reap_interval <= DEFAULT_VISIBILITY_TIMEOUT.total_seconds() / 5

    short = WorkerPool(InMemoryBackend(), TaskRegistry(), visibility_timeout=timedelta(seconds=20))
    assert short.reap_interval <= 20 / 5


def test_workers_claim_with_the_pools_visibility_timeout() -> None:
    backend = InMemoryBackend()
    registry = TaskRegistry()
    seen: list[Job] = []
    backend.enqueue(Job(task="t"))
    claimed_now = datetime.now(UTC)

    def handler(job: Job) -> None:
        seen.append(_stored(backend, job.id))
        pool.stop()

    registry.register("t", handler)
    pool = WorkerPool(
        backend,
        registry,
        workers=1,
        visibility_timeout=timedelta(seconds=42),
        clock=lambda: claimed_now,
    )

    assert pool.run() is True

    [during_run] = seen
    assert during_run.locked_until == claimed_now + timedelta(seconds=42)


def test_workers_extend_their_claims_at_the_pools_heartbeat_interval() -> None:
    extended = threading.Event()
    timeouts: list[timedelta] = []

    class SignallingBackend(InMemoryBackend):
        def extend_claim(
            self,
            job: Job,
            *,
            now: datetime | None = None,
            visibility_timeout: timedelta = DEFAULT_VISIBILITY_TIMEOUT,
        ) -> Job:
            timeouts.append(visibility_timeout)
            result = super().extend_claim(job, now=now, visibility_timeout=visibility_timeout)
            extended.set()
            return result

    backend = SignallingBackend()
    registry = TaskRegistry()
    backend.enqueue(Job(task="t"))

    def handler(job: Job) -> None:
        # A handler that is still running when its claim needs extending (D047).
        assert extended.wait(timeout=10)
        pool.stop()

    registry.register("t", handler)
    pool = WorkerPool(
        backend,
        registry,
        workers=1,
        visibility_timeout=timedelta(seconds=42),
        heartbeat_interval=0.001,
    )

    assert pool.run() is True

    assert extended.is_set()
    assert set(timeouts) == {timedelta(seconds=42)}


def test_workers_get_the_pools_max_run_time(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[timedelta | None] = []
    real = pool_module.Worker

    def spy(*args: Any, **kwargs: Any) -> Worker:
        seen.append(kwargs["max_run_time"])
        return real(*args, **kwargs)  # type: ignore[no-any-return]

    monkeypatch.setattr(pool_module, "Worker", spy)
    limit = timedelta(hours=1)

    WorkerPool(InMemoryBackend(), TaskRegistry(), workers=3, max_run_time=limit)
    WorkerPool(InMemoryBackend(), TaskRegistry(), workers=2)

    assert seen == [limit] * 3 + [None] * 2


def test_workers_retry_with_the_pools_backoff_and_rng() -> None:
    backend = InMemoryBackend()
    registry = TaskRegistry()
    now = datetime.now(UTC)
    policy = Backoff(base=timedelta(hours=1), cap=timedelta(hours=1))
    expected = policy.delay(1, rng=random.Random(9))
    job = backend.enqueue(Job(task="t", run_at=now - timedelta(minutes=1)))

    def handler(job: Job) -> None:
        pool.stop()
        raise RuntimeError("down")

    registry.register("t", handler)
    pool = WorkerPool(
        backend, registry, workers=1, backoff=policy, rng=random.Random(9), clock=lambda: now
    )

    assert pool.run() is True

    assert _stored(backend, job.id).run_at == now + expected


def test_the_reaper_log_does_not_claim_a_queue(caplog: pytest.LogCaptureFixture) -> None:
    # reap() covers every queue (D013), so its record must not read as one queue's.
    backend = InMemoryBackend()
    backend.enqueue(Job(task="t", queue="elsewhere"))
    start = datetime.now(UTC)
    backend.claim("elsewhere", now=start, visibility_timeout=timedelta(seconds=1))
    pool = WorkerPool(backend, TaskRegistry(), queue="idle", clock=lambda: start + timedelta(1))

    with caplog.at_level("INFO", logger="taskq.pool"):
        assert pool.reap_once() == 1

    [record] = [r for r in caplog.records if r.getMessage() == "reaped expired claims"]
    assert record.reaped == 1  # type: ignore[attr-defined]
    assert not hasattr(record, "queue")


# --- construction ---


@pytest.mark.parametrize(
    "kwargs",
    [
        {"workers": 0},
        {"reap_interval": 0},
        {"reap_interval": -1.0},
        {"reap_interval": float("nan")},
        {"reap_interval": float("inf")},
        {"shutdown_timeout": -1.0},
        {"shutdown_timeout": float("nan")},
        {"shutdown_timeout": float("inf")},
        {"visibility_timeout": timedelta(seconds=-5)},
        {"idle_wait": 0},
        {"visibility_timeout": timedelta(0)},
        {"heartbeat_interval": 0},
        {"heartbeat_interval": float("nan")},
        {"heartbeat_interval": float("inf")},
        {"heartbeat_interval": 60.0, "visibility_timeout": timedelta(seconds=60)},
        {"max_run_time": timedelta(0)},
        {"max_run_time": timedelta(seconds=59), "visibility_timeout": timedelta(seconds=60)},
    ],
)
def test_invalid_settings_are_rejected(kwargs: dict[str, object]) -> None:
    with pytest.raises(ValueError):
        WorkerPool(InMemoryBackend(), TaskRegistry(), **kwargs)  # type: ignore[arg-type]


@pytest.mark.parametrize("queue", ["a\x00b", "\udcff"], ids=["nul", "lone-surrogate"])
def test_a_queue_name_postgres_cannot_store_is_refused_at_construction(queue: str) -> None:
    with pytest.raises(ValueError, match="queue must"):
        WorkerPool(InMemoryBackend(), TaskRegistry(), queue=queue)


# --- rate limits (D028) ---


def test_a_pools_workers_wait_for_the_next_token(backend: Backend) -> None:
    # One worker, so the virtual time its waits add up to is the time that passed.
    t0 = datetime(2030, 1, 1, tzinfo=UTC)
    now = t0
    backend.set_rate_limit("default", RateLimit(rate=10, burst=1), now=t0)
    for _ in range(5):
        backend.enqueue(Job(task="t", run_at=t0))
    ran: list[datetime] = []
    registry = TaskRegistry()

    def wait(seconds: float) -> None:
        nonlocal now
        now += timedelta(seconds=seconds)
        if now > t0 + timedelta(seconds=30):  # a regression fails instead of hanging
            pool.stop()

    @registry.task("t")
    def handle(job: Job) -> None:
        ran.append(now)
        if len(ran) == 5:
            pool.stop()

    pool = WorkerPool(backend, registry, workers=1, clock=lambda: now, wait=wait)

    assert _Running(pool).finish() is True

    assert len(ran) == 5
    assert timedelta(seconds=0.4) <= ran[-1] - t0 < timedelta(seconds=0.401)
    _join_pool_threads()


def test_only_one_worker_of_a_pool_waits_for_the_next_token(backend: Backend) -> None:
    # The clock stands still, so once the burst is spent every claim is refused.
    workers = 4
    t0 = datetime(2030, 1, 1, tzinfo=UTC)
    refused = threading.Semaphore(0)

    class _CountingRefusals:
        def __getattr__(self, name: str) -> object:
            return getattr(backend, name)

        def claim_or_next_token(self, *args: Any, **kwargs: Any) -> ClaimResult:
            result = backend.claim_or_next_token(*args, **kwargs)
            if result.next_token_at is not None:
                refused.release()
            return result

    backend.set_rate_limit("default", RateLimit(rate=10, burst=3), now=t0)
    for _ in range(10):
        backend.enqueue(Job(task="t", run_at=t0))
    ran: list[uuid.UUID] = []
    waits: list[float] = []
    stopped = threading.Event()

    def wait(seconds: float) -> None:
        waits.append(seconds)
        assert stopped.wait(TIMEOUT)

    registry = TaskRegistry()
    registry.register("t", lambda job: ran.append(job.id))
    pool = WorkerPool(
        cast(Backend, _CountingRefusals()),
        registry,
        workers=workers,
        clock=lambda: t0,
        wait=wait,
    )
    running = _Running(pool)
    for _ in range(workers):
        assert refused.acquire(timeout=TIMEOUT)
    pool.stop()
    stopped.set()

    assert running.finish() is True
    assert len(ran) == 3
    assert waits == [0.1]  # the other three queued for their turn, not for a timer
    _join_pool_threads()


def test_a_worker_gives_up_its_turn_before_it_runs_the_job(backend: Backend) -> None:
    # Each handler waits for the other, so the second token has to be claimed
    # while the first job is still running.
    t0 = datetime(2030, 1, 1, tzinfo=UTC)
    now = t0
    clock_lock = threading.Lock()
    backend.set_rate_limit("default", RateLimit(rate=10, burst=1), now=t0)
    # Claimed in this order: the bucket hands out one job at a time.
    for n in range(3):
        backend.enqueue(Job(task="t", payload={"n": n}, run_at=t0 + timedelta(seconds=n - 3)))
    meeting = threading.Barrier(2, timeout=TIMEOUT)
    met = threading.Semaphore(0)

    stopped = threading.Event()

    def wait(seconds: float) -> None:
        nonlocal now
        if seconds < 0.5:  # a wait for a token: let that much time pass
            with clock_lock:
                now += timedelta(seconds=seconds)
        else:  # idle: time must not run on, or the claims in flight would expire
            assert stopped.wait(TIMEOUT)

    def handle(job: Job) -> None:
        if job.payload["n"] > 0:  # the first job returns at once; the other two must overlap
            meeting.wait()
            met.release()

    registry = TaskRegistry()
    registry.register("t", handle)
    pool = WorkerPool(backend, registry, workers=2, clock=lambda: now, wait=wait)
    running = _Running(pool)

    assert met.acquire(timeout=TIMEOUT)
    assert met.acquire(timeout=TIMEOUT)
    pool.stop()
    stopped.set()
    assert running.finish() is True
    _join_pool_threads()


def test_stop_ends_the_wait_for_a_token_and_for_a_turn() -> None:
    # Real waits: a token every 1000 s and an hour-long idle_wait, so run() can
    # only return in time if stop() ends both kinds of waiting.
    workers = 4
    refused = threading.Semaphore(0)

    class _CountingRefusals(InMemoryBackend):
        def claim_or_next_token(self, *args: Any, **kwargs: Any) -> ClaimResult:
            result = super().claim_or_next_token(*args, **kwargs)
            if result.next_token_at is not None:
                refused.release()
            return result

    backend = _CountingRefusals()
    backend.set_rate_limit("default", RateLimit(rate=0.001, burst=1))
    first = backend.enqueue(Job(task="t"))
    second = backend.enqueue(Job(task="t"))
    registry = TaskRegistry()
    registry.register("t", lambda job: None)
    running = _Running(WorkerPool(backend, registry, workers=workers, idle_wait=3600))
    for _ in range(workers):
        assert refused.acquire(timeout=TIMEOUT)

    assert running.stop() is True
    assert _stored(backend, first.id).status is JobStatus.SUCCEEDED
    assert _stored(backend, second.id).status is JobStatus.QUEUED
    _join_pool_threads()
