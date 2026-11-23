"""Contract tests every Backend must pass.

The `backend` fixture (tests/conftest.py) is parametrized over all backends.
"""

from __future__ import annotations

import dataclasses
import random
import threading
import uuid
from datetime import UTC, datetime, timedelta

import pytest

from taskq import Backend, Backoff, Job, JobStatus
from taskq.job import _now


def test_get_unknown_job_returns_none(backend: Backend) -> None:
    assert backend.get(uuid.uuid4()) is None


def test_enqueue_then_get_round_trips_every_field(backend: Backend) -> None:
    job = Job(
        task="resize_image",
        payload={"path": "a.png", "sizes": [64, 128], "opts": {"crop": True, "q": None}},
        queue="images",
        # Non-default lifecycle fields, so a backend that drops or hard-codes
        # any of them on the way in or out fails here.
        status=JobStatus.RUNNING,
        attempts=2,
        max_attempts=5,
        last_error="timeout talking to the image service",
        run_at=datetime(2030, 1, 2, 3, 4, 5, 123456, tzinfo=UTC),
        created_at=datetime(2030, 1, 1, tzinfo=UTC),
    )
    assert backend.enqueue(job) is job
    assert backend.get(job.id) == job


def test_claim_empty_returns_none(backend: Backend) -> None:
    assert backend.claim() is None


def test_enqueue_claim_ack(backend: Backend) -> None:
    job = backend.enqueue(Job(task="send_email", payload={"to": "a@example.com"}))
    claimed = backend.claim()
    assert claimed is not None and claimed.id == job.id
    assert claimed.status is JobStatus.RUNNING
    assert claimed.attempts == 1

    backend.ack(job.id)
    stored = backend.get(job.id)
    assert stored is not None and stored.status is JobStatus.SUCCEEDED
    assert backend.claim() is None


def test_fifo_order(backend: Backend) -> None:
    t0 = _now()
    first = backend.enqueue(Job(task="a", run_at=t0))
    backend.enqueue(Job(task="b", run_at=t0 + timedelta(seconds=1)))
    claimed = backend.claim(now=t0 + timedelta(seconds=2))
    assert claimed is not None and claimed.id == first.id


def test_same_run_at_claims_the_job_created_first(backend: Backend) -> None:
    t0 = _now()
    # Enqueued in the opposite order to created_at, so insertion order alone
    # would pick the wrong job.
    newer = backend.enqueue(Job(task="newer", run_at=t0, created_at=t0))
    older = backend.enqueue(Job(task="older", run_at=t0, created_at=t0 - timedelta(seconds=1)))
    first = backend.claim(now=t0)
    second = backend.claim(now=t0)
    assert first is not None and first.id == older.id
    assert second is not None and second.id == newer.id


def test_claim_marks_job_running_and_counts_the_attempt(backend: Backend) -> None:
    job = backend.enqueue(Job(task="t", payload={"k": [1, 2]}, max_attempts=4))
    claimed = backend.claim()
    assert claimed is not None
    assert (claimed.status, claimed.attempts) == (JobStatus.RUNNING, 1)
    # The returned job is the stored job: every other field is unchanged.
    assert backend.get(job.id) == claimed
    assert (claimed.task, claimed.payload, claimed.max_attempts) == ("t", {"k": [1, 2]}, 4)
    # A RUNNING job is not claimed again.
    assert backend.claim() is None


@pytest.mark.parametrize("status", [JobStatus.RUNNING, JobStatus.SUCCEEDED, JobStatus.DEAD])
def test_due_jobs_that_are_not_queued_are_not_claimed(backend: Backend, status: JobStatus) -> None:
    backend.enqueue(Job(task="t", status=status))
    assert backend.claim() is None


def test_claim_rejects_naive_now(backend: Backend) -> None:
    backend.enqueue(Job(task="t"))
    with pytest.raises(ValueError, match="timezone-aware"):
        backend.claim(now=datetime(2030, 1, 1))


def test_future_jobs_not_claimed(backend: Backend) -> None:
    t0 = _now()
    backend.enqueue(Job(task="later", run_at=t0 + timedelta(hours=1)))
    assert backend.claim(now=t0) is None


def test_queues_are_isolated(backend: Backend) -> None:
    backend.enqueue(Job(task="x", queue="emails"))
    assert backend.claim("default") is None
    assert backend.claim("emails") is not None


def test_retry_then_dead(backend: Backend) -> None:
    job = backend.enqueue(Job(task="flaky", max_attempts=2))

    backend.claim()
    assert backend.fail(job.id, "boom").status is JobStatus.QUEUED

    backend.claim()
    dead = backend.fail(job.id, "boom again")
    assert dead.status is JobStatus.DEAD
    assert dead.attempts == 2
    assert dead.last_error == "boom again"
    assert backend.claim() is None


def test_ack_requires_running(backend: Backend) -> None:
    job = backend.enqueue(Job(task="x"))
    with pytest.raises(ValueError):
        backend.ack(job.id)


def test_fail_requeues_with_the_error_until_attempts_run_out(backend: Backend) -> None:
    job = backend.enqueue(Job(task="flaky", payload={"n": 1}, max_attempts=3))
    claimed = backend.claim()
    assert claimed is not None
    # A copy, because InMemoryBackend hands out its stored Job objects.
    before = dataclasses.replace(claimed)

    failed = backend.fail(job.id, "connection reset")
    # Only status and last_error changed (attempts was counted by the claim),
    # and fail() returns the job as stored.
    expected = dataclasses.replace(before, status=JobStatus.QUEUED, last_error="connection reset")
    assert failed == expected
    assert backend.get(job.id) == expected

    # The requeued job is claimable again, and the next claim counts attempt 2.
    reclaimed = backend.claim()
    assert reclaimed is not None and reclaimed.id == job.id
    assert (reclaimed.status, reclaimed.attempts) == (JobStatus.RUNNING, 2)
    assert reclaimed.last_error == "connection reset"


def test_fail_with_max_attempts_one_goes_straight_to_dead(backend: Backend) -> None:
    job = backend.enqueue(Job(task="once", max_attempts=1))
    backend.claim()
    dead = backend.fail(job.id, "boom")
    assert (dead.status, dead.attempts, dead.last_error) == (JobStatus.DEAD, 1, "boom")
    assert backend.get(job.id) == dead


def test_ack_after_a_retry_succeeds(backend: Backend) -> None:
    job = backend.enqueue(Job(task="flaky", max_attempts=2))
    backend.claim()
    backend.fail(job.id, "boom")
    backend.claim()
    backend.ack(job.id)
    stored = backend.get(job.id)
    assert stored is not None
    # last_error is kept from the failed attempt: it is history, not current state.
    assert (stored.status, stored.attempts, stored.last_error) == (
        JobStatus.SUCCEEDED,
        2,
        "boom",
    )


def test_failed_job_is_not_claimable_until_its_backoff_elapses(backend: Backend) -> None:
    t0 = datetime(2030, 1, 1, tzinfo=UTC)
    job = backend.enqueue(Job(task="flaky", run_at=t0, max_attempts=3))
    claimed = backend.claim(now=t0)
    assert claimed is not None

    # A seeded delay with a microsecond part, so a backend that rounds the
    # stored run_at (or drops it) fails the boundary checks below.
    delay = Backoff(base=timedelta(seconds=1), cap=timedelta(minutes=1)).delay(
        claimed.attempts, rng=random.Random(8)
    )
    assert delay.microseconds != 0
    retry_at = t0 + delay
    failed = backend.fail(job.id, "boom", retry_at=retry_at)
    assert (failed.status, failed.run_at) == (JobStatus.QUEUED, retry_at)
    assert backend.get(job.id) == failed

    # One microsecond early: still waiting out its backoff.
    assert backend.claim(now=retry_at - timedelta(microseconds=1)) is None
    reclaimed = backend.claim(now=retry_at)
    assert reclaimed is not None and reclaimed.id == job.id
    assert reclaimed.attempts == 2


def test_a_backing_off_job_does_not_hold_up_the_queue(backend: Backend) -> None:
    t0 = datetime(2030, 1, 1, tzinfo=UTC)
    flaky = backend.enqueue(Job(task="flaky", run_at=t0, created_at=t0, max_attempts=3))
    backend.claim(now=t0)
    retry_at = t0 + timedelta(minutes=5)
    assert backend.fail(flaky.id, "boom", retry_at=retry_at).status is JobStatus.QUEUED
    # Created later, but due now: it is claimed while the retry waits...
    other = backend.enqueue(Job(task="other", run_at=t0, created_at=t0 + timedelta(seconds=1)))
    claimed = backend.claim(now=t0 + timedelta(minutes=1))
    assert claimed is not None and claimed.id == other.id
    # ...and the retry is still waiting afterwards.
    assert backend.claim(now=t0 + timedelta(minutes=1)) is None
    retried = backend.claim(now=retry_at)
    assert retried is not None and retried.id == flaky.id


def test_retry_at_is_ignored_when_the_job_goes_dead(backend: Backend) -> None:
    t0 = datetime(2030, 1, 1, tzinfo=UTC)
    job = backend.enqueue(Job(task="once", run_at=t0, max_attempts=1))
    backend.claim(now=t0)
    dead = backend.fail(job.id, "boom", retry_at=t0 + timedelta(hours=1))
    assert (dead.status, dead.run_at) == (JobStatus.DEAD, t0)
    assert backend.get(job.id) == dead


def test_fail_rejects_a_naive_retry_at_and_changes_nothing(backend: Backend) -> None:
    job = backend.enqueue(Job(task="t"))
    claimed = backend.claim()
    assert claimed is not None
    before = dataclasses.replace(claimed)  # a copy: InMemoryBackend stores the job itself
    with pytest.raises(ValueError, match="retry_at must be timezone-aware"):
        backend.fail(job.id, "boom", retry_at=datetime(2030, 1, 1))
    assert backend.get(job.id) == before


@pytest.mark.parametrize("op", ["ack", "fail"])
def test_ack_and_fail_unknown_job_raise_key_error(backend: Backend, op: str) -> None:
    with pytest.raises(KeyError):
        _finish(backend, op, uuid.uuid4())


@pytest.mark.parametrize("op", ["ack", "fail"])
@pytest.mark.parametrize("status", [JobStatus.QUEUED, JobStatus.SUCCEEDED, JobStatus.DEAD])
def test_ack_and_fail_require_running_and_change_nothing(
    backend: Backend, op: str, status: JobStatus
) -> None:
    job = backend.enqueue(Job(task="x", status=status, attempts=1, last_error="earlier"))
    before = dataclasses.replace(job)  # a copy: InMemoryBackend stores `job` itself
    with pytest.raises(ValueError, match="not running"):
        _finish(backend, op, job.id)
    assert backend.get(job.id) == before


def test_a_job_can_only_be_finished_once(backend: Backend) -> None:
    job = backend.enqueue(Job(task="x"))
    backend.claim()
    backend.ack(job.id)
    with pytest.raises(ValueError):
        backend.ack(job.id)
    with pytest.raises(ValueError):
        backend.fail(job.id, "late failure")
    stored = backend.get(job.id)
    assert stored is not None
    assert (stored.status, stored.last_error) == (JobStatus.SUCCEEDED, None)


def _finish(backend: Backend, op: str, job_id: uuid.UUID) -> None:
    if op == "ack":
        backend.ack(job_id)
    else:
        # With a retry_at, so tests that expect a refused fail() to change
        # nothing also check that it leaves run_at alone.
        backend.fail(job_id, "boom", retry_at=_FAR_FUTURE)


_FAR_FUTURE = datetime(2100, 1, 1, tzinfo=UTC)


def test_concurrent_claims_never_double_claim(backend: Backend) -> None:
    # On Postgres every claim opens its own connection, so this is n_threads
    # sessions racing for the same rows.
    n, n_threads = 500, 8
    jobs = [backend.enqueue(Job(task=f"t{i}")) for i in range(n)]

    claimed: list[uuid.UUID] = []
    failures: list[BaseException] = []
    lock = threading.Lock()
    # timeout: if a thread never arrives, the others fail with
    # BrokenBarrierError (collected below) instead of hanging the test run.
    start = threading.Barrier(n_threads, timeout=30)

    def worker() -> None:
        try:
            start.wait()
            while (job := backend.claim()) is not None:
                with lock:
                    claimed.append(job.id)
        except BaseException as exc:
            with lock:
                failures.append(exc)

    threads = [threading.Thread(target=worker) for _ in range(n_threads)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    # Re-raise in the test thread: an exception in a worker thread would
    # otherwise only show up as a short count below.
    if failures:
        raise failures[0]
    # No double claims: every claimed id is distinct...
    assert len(claimed) == len(set(claimed))
    # ...and no lost jobs: every job was claimed, exactly once.
    assert set(claimed) == {job.id for job in jobs}
    for job in jobs:
        stored = backend.get(job.id)
        assert stored is not None
        assert (stored.status, stored.attempts) == (JobStatus.RUNNING, 1)


def test_concurrent_ack_and_fail_on_one_job_have_exactly_one_winner(backend: Backend) -> None:
    # Several threads race to finish each running job, half with ack and half
    # with fail. Exactly one call per job may succeed; every other call must
    # raise ValueError, and the stored state must be the winner's.
    n, n_threads = 50, 4
    jobs = [backend.enqueue(Job(task=f"t{i}", max_attempts=1)) for i in range(n)]
    for _ in jobs:
        assert backend.claim() is not None

    wins: dict[uuid.UUID, list[str]] = {job.id: [] for job in jobs}
    failures: list[BaseException] = []
    lock = threading.Lock()
    start = threading.Barrier(n_threads, timeout=30)

    def worker(op: str) -> None:
        try:
            start.wait()
            for job in jobs:
                try:
                    _finish(backend, op, job.id)
                except ValueError:
                    continue
                with lock:
                    wins[job.id].append(op)
        except BaseException as exc:
            with lock:
                failures.append(exc)

    ops = ["ack", "fail"] * (n_threads // 2)
    threads = [threading.Thread(target=worker, args=(op,)) for op in ops]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    if failures:
        raise failures[0]
    # The winner's write, and nothing from the losers.
    expected = {"ack": (JobStatus.SUCCEEDED, None), "fail": (JobStatus.DEAD, "boom")}
    for job in jobs:
        assert len(wins[job.id]) == 1, (job.id, wins[job.id])
        stored = backend.get(job.id)
        assert stored is not None
        assert (stored.status, stored.last_error) == expected[wins[job.id][0]]
        assert stored.attempts == 1


@pytest.mark.parametrize(
    "kwargs",
    [
        {"task": ""},
        {"task": "x", "max_attempts": 0},
        {"task": "x", "run_at": datetime(2030, 1, 1)},
        {"task": "x", "created_at": datetime(2030, 1, 1)},
    ],
    ids=["empty_task", "zero_max_attempts", "naive_run_at", "naive_created_at"],
)
def test_job_validation(kwargs: dict[str, object]) -> None:
    with pytest.raises(ValueError):
        Job(**kwargs)  # type: ignore[arg-type]
