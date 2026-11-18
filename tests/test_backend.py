"""Contract tests every Backend must pass."""

from __future__ import annotations

import threading
from datetime import timedelta

import pytest

from taskq import InMemoryBackend, Job, JobStatus
from taskq.job import _now


@pytest.fixture
def backend() -> InMemoryBackend:
    return InMemoryBackend()


def test_claim_empty_returns_none(backend: InMemoryBackend) -> None:
    assert backend.claim() is None


def test_enqueue_claim_ack(backend: InMemoryBackend) -> None:
    job = backend.enqueue(Job(task="send_email", payload={"to": "a@example.com"}))
    claimed = backend.claim()
    assert claimed is not None and claimed.id == job.id
    assert claimed.status is JobStatus.RUNNING
    assert claimed.attempts == 1

    backend.ack(job.id)
    stored = backend.get(job.id)
    assert stored is not None and stored.status is JobStatus.SUCCEEDED
    assert backend.claim() is None


def test_fifo_order(backend: InMemoryBackend) -> None:
    t0 = _now()
    first = backend.enqueue(Job(task="a", run_at=t0))
    backend.enqueue(Job(task="b", run_at=t0 + timedelta(seconds=1)))
    claimed = backend.claim(now=t0 + timedelta(seconds=2))
    assert claimed is not None and claimed.id == first.id


def test_future_jobs_not_claimed(backend: InMemoryBackend) -> None:
    t0 = _now()
    backend.enqueue(Job(task="later", run_at=t0 + timedelta(hours=1)))
    assert backend.claim(now=t0) is None


def test_queues_are_isolated(backend: InMemoryBackend) -> None:
    backend.enqueue(Job(task="x", queue="emails"))
    assert backend.claim("default") is None
    assert backend.claim("emails") is not None


def test_retry_then_dead(backend: InMemoryBackend) -> None:
    job = backend.enqueue(Job(task="flaky", max_attempts=2))

    backend.claim()
    assert backend.fail(job.id, "boom").status is JobStatus.QUEUED

    backend.claim()
    dead = backend.fail(job.id, "boom again")
    assert dead.status is JobStatus.DEAD
    assert dead.attempts == 2
    assert dead.last_error == "boom again"
    assert backend.claim() is None


def test_ack_requires_running(backend: InMemoryBackend) -> None:
    job = backend.enqueue(Job(task="x"))
    with pytest.raises(ValueError):
        backend.ack(job.id)


def test_concurrent_claims_never_double_claim(backend: InMemoryBackend) -> None:
    n = 200
    for i in range(n):
        backend.enqueue(Job(task=f"t{i}"))

    claimed: list[str] = []
    lock = threading.Lock()

    def worker() -> None:
        while (job := backend.claim()) is not None:
            with lock:
                claimed.append(str(job.id))

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert len(claimed) == n
    assert len(set(claimed)) == n


@pytest.mark.parametrize("kwargs", [{"task": ""}, {"task": "x", "max_attempts": 0}])
def test_job_validation(kwargs: dict[str, object]) -> None:
    with pytest.raises(ValueError):
        Job(**kwargs)  # type: ignore[arg-type]
