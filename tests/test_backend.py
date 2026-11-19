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


@pytest.mark.postgres_pending("claim lands in #4")
def test_claim_empty_returns_none(backend: Backend) -> None:
    assert backend.claim() is None


@pytest.mark.postgres_pending("claim/ack/fail land in #4 and #5")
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


@pytest.mark.postgres_pending("claim lands in #4")
def test_fifo_order(backend: Backend) -> None:
    t0 = _now()
    first = backend.enqueue(Job(task="a", run_at=t0))
    backend.enqueue(Job(task="b", run_at=t0 + timedelta(seconds=1)))
    claimed = backend.claim(now=t0 + timedelta(seconds=2))
    assert claimed is not None and claimed.id == first.id


@pytest.mark.postgres_pending("claim lands in #4")
def test_future_jobs_not_claimed(backend: Backend) -> None:
    t0 = _now()
    backend.enqueue(Job(task="later", run_at=t0 + timedelta(hours=1)))
    assert backend.claim(now=t0) is None


@pytest.mark.postgres_pending("claim lands in #4")
def test_queues_are_isolated(backend: Backend) -> None:
    backend.enqueue(Job(task="x", queue="emails"))
    assert backend.claim("default") is None
    assert backend.claim("emails") is not None


@pytest.mark.postgres_pending("claim/ack/fail land in #4 and #5")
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


@pytest.mark.postgres_pending("claim lands in #4")
def test_concurrent_claims_never_double_claim(backend: Backend) -> None:
    n = 200
    for i in range(n):
        backend.enqueue(Job(task=f"t{i}"))

    claimed: list[str] = []
    failures: list[BaseException] = []
    lock = threading.Lock()

    def worker() -> None:
        try:
            while (job := backend.claim()) is not None:
                with lock:
                    claimed.append(str(job.id))
        except BaseException as exc:
            with lock:
                failures.append(exc)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    # Re-raise in the test thread: an exception in a worker thread would
    # otherwise only show up as a short count below.
    if failures:
        raise failures[0]
    assert len(claimed) == n
    assert len(set(claimed)) == n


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
