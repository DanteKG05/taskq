"""Contract tests every Backend must pass.

The `backend` fixture (tests/conftest.py) is parametrized over all backends.
Tests marked `postgres_pending` use operations PostgresBackend does not have
yet; they are strict xfails on Postgres until those land, then the marker goes.
"""

from __future__ import annotations

import threading
import uuid
from datetime import UTC, datetime, timedelta

import pytest

from taskq import Backend, Job, JobStatus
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


@pytest.mark.postgres_pending("ack/fail land in #5")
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


@pytest.mark.postgres_pending("ack/fail land in #5")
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


@pytest.mark.postgres_pending("ack lands in #5")
def test_ack_requires_running(backend: Backend) -> None:
    job = backend.enqueue(Job(task="x"))
    with pytest.raises(ValueError):
        backend.ack(job.id)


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
