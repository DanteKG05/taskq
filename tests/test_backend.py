"""Contract tests every Backend must pass.

The `backend` fixture (tests/conftest.py) is parametrized over all backends.
"""

from __future__ import annotations

import dataclasses
import inspect
import random
import threading
import uuid
from collections.abc import Callable
from datetime import UTC, datetime, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo

import psycopg
import pytest

from taskq import (
    Backend,
    Backoff,
    ClaimLostError,
    ClaimResult,
    Job,
    JobStatus,
    NotDeadError,
    PostgresBackend,
    RateLimit,
)
from taskq.backend import CLAIM_EXPIRED_ERROR, DEFAULT_VISIBILITY_TIMEOUT, oldest_due_ages
from taskq.job import (
    MAX_ATTEMPTS_LIMIT,
    MAX_IDEMPOTENCY_KEY_LENGTH,
    MAX_PRIORITY,
    MAX_QUEUE_LENGTH,
    MIN_PRIORITY,
    _now,
    require_storable_queue,
)


def _claim(backend: Backend, queue: str = "default", **kwargs: Any) -> Job:
    """Claim a job, failing the test if there is none."""
    claimed = backend.claim(queue, **kwargs)
    assert claimed is not None
    return claimed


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
        claim_id=uuid.uuid4(),
        locked_until=datetime(2030, 1, 2, 3, 9, 5, 654321, tzinfo=UTC),
        idempotency_key="resize:a.png",
        priority=7,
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

    backend.ack(claimed)
    stored = backend.get(job.id)
    assert stored is not None and stored.status is JobStatus.SUCCEEDED
    assert (stored.claim_id, stored.locked_until) == (None, None)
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
    backend.enqueue(Job(task="flaky", max_attempts=2))

    assert backend.fail(_claim(backend), "boom").status is JobStatus.QUEUED

    dead = backend.fail(_claim(backend), "boom again")
    assert dead.status is JobStatus.DEAD
    assert dead.attempts == 2
    assert dead.last_error == "boom again"
    assert backend.claim() is None


def test_ack_requires_running(backend: Backend) -> None:
    job = backend.enqueue(Job(task="x"))
    with pytest.raises(ClaimLostError):
        backend.ack(job)


def test_fail_requeues_with_the_error_until_attempts_run_out(backend: Backend) -> None:
    job = backend.enqueue(Job(task="flaky", payload={"n": 1}, max_attempts=3))
    claimed = _claim(backend)

    failed = backend.fail(claimed, "connection reset")
    # Only status and last_error changed (attempts was counted by the claim),
    # the claim is released, and fail() returns the job as stored.
    expected = dataclasses.replace(
        claimed,
        status=JobStatus.QUEUED,
        last_error="connection reset",
        claim_id=None,
        locked_until=None,
    )
    assert failed == expected
    assert backend.get(job.id) == expected

    # The requeued job is claimable again, and the next claim counts attempt 2.
    reclaimed = backend.claim()
    assert reclaimed is not None and reclaimed.id == job.id
    assert (reclaimed.status, reclaimed.attempts) == (JobStatus.RUNNING, 2)
    assert reclaimed.last_error == "connection reset"


def test_fail_with_max_attempts_one_goes_straight_to_dead(backend: Backend) -> None:
    job = backend.enqueue(Job(task="once", max_attempts=1))
    dead = backend.fail(_claim(backend), "boom")
    assert (dead.status, dead.attempts, dead.last_error) == (JobStatus.DEAD, 1, "boom")
    assert backend.get(job.id) == dead


def test_ack_after_a_retry_succeeds(backend: Backend) -> None:
    job = backend.enqueue(Job(task="flaky", max_attempts=2))
    backend.fail(_claim(backend), "boom")
    backend.ack(_claim(backend))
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
    failed = backend.fail(claimed, "boom", retry_at=retry_at)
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
    retry_at = t0 + timedelta(minutes=5)
    failed = backend.fail(_claim(backend, now=t0), "boom", retry_at=retry_at)
    assert failed.status is JobStatus.QUEUED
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
    dead = backend.fail(_claim(backend, now=t0), "boom", retry_at=t0 + timedelta(hours=1))
    assert (dead.status, dead.run_at) == (JobStatus.DEAD, t0)
    assert backend.get(job.id) == dead


def test_fail_rejects_a_naive_retry_at_and_changes_nothing(backend: Backend) -> None:
    job = backend.enqueue(Job(task="t"))
    claimed = _claim(backend)
    with pytest.raises(ValueError, match="retry_at must be timezone-aware"):
        backend.fail(claimed, "boom", retry_at=datetime(2030, 1, 1))
    assert backend.get(job.id) == claimed


@pytest.mark.parametrize("op", ["ack", "fail"])
def test_ack_and_fail_unknown_job_raise_key_error(backend: Backend, op: str) -> None:
    with pytest.raises(KeyError):
        _finish(backend, op, Job(task="never_enqueued", claim_id=uuid.uuid4()))


@pytest.mark.parametrize("op", ["ack", "fail"])
@pytest.mark.parametrize("status", [JobStatus.QUEUED, JobStatus.SUCCEEDED, JobStatus.DEAD])
def test_ack_and_fail_require_running_and_change_nothing(
    backend: Backend, op: str, status: JobStatus
) -> None:
    job = backend.enqueue(Job(task="x", status=status, attempts=1, last_error="earlier"))
    before = dataclasses.replace(job)  # a copy: InMemoryBackend stores `job` itself
    # Even with a claim_id: what matters is the stored job's state.
    with pytest.raises(ClaimLostError, match="not running under this claim"):
        _finish(backend, op, dataclasses.replace(job, claim_id=uuid.uuid4()))
    assert backend.get(job.id) == before


def test_a_job_can_only_be_finished_once(backend: Backend) -> None:
    job = backend.enqueue(Job(task="x"))
    claimed = _claim(backend)
    backend.ack(claimed)
    with pytest.raises(ClaimLostError):
        backend.ack(claimed)
    with pytest.raises(ClaimLostError):
        backend.fail(claimed, "late failure")
    stored = backend.get(job.id)
    assert stored is not None
    assert (stored.status, stored.last_error) == (JobStatus.SUCCEEDED, None)


def _finish(backend: Backend, op: str, job: Job) -> None:
    if op == "ack":
        backend.ack(job)
    else:
        # With a retry_at, so tests that expect a refused fail() to change
        # nothing also check that it leaves run_at alone.
        backend.fail(job, "boom", retry_at=_FAR_FUTURE)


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
    for i in range(n):
        backend.enqueue(Job(task=f"t{i}", max_attempts=1))
    jobs = [_claim(backend) for _ in range(n)]

    wins: dict[uuid.UUID, list[str]] = {job.id: [] for job in jobs}
    failures: list[BaseException] = []
    lock = threading.Lock()
    start = threading.Barrier(n_threads, timeout=30)

    def worker(op: str) -> None:
        try:
            start.wait()
            for job in jobs:
                try:
                    _finish(backend, op, job)
                except ClaimLostError:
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


# --- claims, visibility timeout and reaping (D013) ------------------------------

T0 = datetime(2030, 1, 1, tzinfo=UTC)


def test_claim_records_a_new_claim_id_and_when_it_expires(backend: Backend) -> None:
    job = backend.enqueue(Job(task="t", run_at=T0, max_attempts=3))
    first = _claim(backend, now=T0, visibility_timeout=timedelta(seconds=30))
    assert first.claim_id is not None
    assert first.locked_until == T0 + timedelta(seconds=30)
    assert backend.get(job.id) == first

    backend.fail(first, "boom")
    # The default timeout, and a different claim_id for the next claim.
    second = _claim(backend, now=T0)
    assert second.locked_until == T0 + DEFAULT_VISIBILITY_TIMEOUT
    assert second.claim_id is not None and second.claim_id != first.claim_id


@pytest.mark.parametrize("timeout", [timedelta(0), timedelta(seconds=-1)])
def test_claim_rejects_a_visibility_timeout_that_is_not_positive(
    backend: Backend, timeout: timedelta
) -> None:
    job = backend.enqueue(Job(task="t"))
    with pytest.raises(ValueError, match="visibility_timeout must be positive"):
        backend.claim(visibility_timeout=timeout)
    stored = backend.get(job.id)
    assert stored is not None and stored.status is JobStatus.QUEUED


def test_reap_requeues_a_job_once_its_claim_expires(backend: Backend) -> None:
    job = backend.enqueue(Job(task="t", run_at=T0, max_attempts=3))
    claimed = _claim(backend, now=T0, visibility_timeout=timedelta(minutes=1))
    expiry = T0 + timedelta(minutes=1)

    # One microsecond before the expiry the claim still holds...
    assert backend.reap(now=expiry - timedelta(microseconds=1)) == 0
    assert backend.get(job.id) == claimed
    # ...and at the expiry it does not.
    assert backend.reap(now=expiry) == 1

    # The lost run counts as a failed attempt; the job is due again at once.
    reaped = backend.get(job.id)
    assert reaped == dataclasses.replace(
        claimed,
        status=JobStatus.QUEUED,
        last_error=CLAIM_EXPIRED_ERROR,
        claim_id=None,
        locked_until=None,
    )
    assert backend.reap(now=expiry) == 0
    reclaimed = _claim(backend, now=expiry)
    assert (reclaimed.id, reclaimed.attempts) == (job.id, 2)


def test_reap_marks_a_job_dead_when_its_attempts_are_used_up(backend: Backend) -> None:
    job = backend.enqueue(Job(task="t", run_at=T0, max_attempts=1))
    claimed = _claim(backend, now=T0, visibility_timeout=timedelta(seconds=1))
    assert backend.reap(now=T0 + timedelta(hours=1)) == 1
    dead = backend.get(job.id)
    assert dead is not None
    assert (dead.status, dead.attempts, dead.last_error, dead.run_at) == (
        JobStatus.DEAD,
        1,
        CLAIM_EXPIRED_ERROR,
        claimed.run_at,
    )
    assert backend.claim(now=T0 + timedelta(hours=1)) is None


def test_reap_takes_only_expired_claims_from_every_queue(backend: Backend) -> None:
    short, long = timedelta(seconds=10), timedelta(hours=1)
    for queue in ("a", "b"):
        backend.enqueue(Job(task="expires", queue=queue, run_at=T0, created_at=T0))
        backend.enqueue(Job(task="holds", queue=queue, run_at=T0, created_at=T0 + long))
        _claim(backend, queue, now=T0, visibility_timeout=short)
        _claim(backend, queue, now=T0, visibility_timeout=long)
    others = [
        backend.enqueue(Job(task="t", status=status, run_at=T0))
        for status in (JobStatus.QUEUED, JobStatus.SUCCEEDED, JobStatus.DEAD)
    ]
    before = [dataclasses.replace(job) for job in others]  # InMemoryBackend stores them

    assert backend.reap(now=T0 + timedelta(minutes=1)) == 2
    for queue in ("a", "b"):
        # The reaped job is claimable again; the one still within its timeout is not.
        reclaimed = _claim(backend, queue, now=T0 + timedelta(minutes=1))
        assert reclaimed.task == "expires"
        assert backend.claim(queue, now=T0 + timedelta(minutes=1)) is None
    assert [backend.get(job.id) for job in others] == before


def test_reap_rejects_naive_now(backend: Backend) -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        backend.reap(now=datetime(2030, 1, 1))


@pytest.mark.parametrize("op", ["ack", "fail"])
def test_a_reaped_and_reclaimed_job_cannot_be_finished_by_its_old_claim(
    backend: Backend, op: str
) -> None:
    job = backend.enqueue(Job(task="t", run_at=T0, max_attempts=3))
    stale = _claim(backend, now=T0, visibility_timeout=timedelta(seconds=1))
    later = T0 + timedelta(minutes=1)

    # Reaped while its worker was still busy: finishing it now changes nothing.
    assert backend.reap(now=later) == 1
    reaped = backend.get(job.id)
    with pytest.raises(ClaimLostError, match="not running under this claim"):
        _finish(backend, op, stale)
    assert backend.get(job.id) == reaped

    # Claimed again by another worker: the old claim still changes nothing
    # (not the status, not last_error, and a stale fail() does not move run_at).
    current = _claim(backend, now=later)
    with pytest.raises(ClaimLostError, match="not running under this claim"):
        _finish(backend, op, stale)
    assert backend.get(job.id) == current
    # The current claim finishes it.
    backend.ack(current)
    acked = backend.get(job.id)
    assert acked is not None and acked.status is JobStatus.SUCCEEDED


@pytest.mark.parametrize("op", ["ack", "fail"])
def test_ack_and_fail_need_the_claim_id(backend: Backend, op: str) -> None:
    job = backend.enqueue(Job(task="t"))
    claimed = _claim(backend)
    # The right job id alone is not enough.
    with pytest.raises(ClaimLostError):
        _finish(backend, op, dataclasses.replace(claimed, claim_id=None))
    with pytest.raises(ClaimLostError):
        _finish(backend, op, dataclasses.replace(claimed, claim_id=uuid.uuid4()))
    assert backend.get(job.id) == claimed


@pytest.mark.parametrize("op", ["ack", "fail"])
def test_a_job_object_from_before_the_claim_cannot_finish_it(backend: Backend, op: str) -> None:
    # The Job passed to enqueue, or read with get() before the claim, does not
    # pick up the claim_id later: the backend never changes a caller's object.
    job = backend.enqueue(Job(task="t"))
    read_before = backend.get(job.id)
    assert read_before is not None
    claimed = _claim(backend)
    for stale in (job, read_before):
        assert stale.claim_id is None
        with pytest.raises(ClaimLostError):
            _finish(backend, op, stale)
    assert backend.get(job.id) == claimed


def test_an_expired_claim_can_still_finish_until_the_job_is_reaped(backend: Backend) -> None:
    # The rule is "the claim is current", not "the timeout has not passed":
    # a slow worker that finishes before the reaper runs still records its
    # result, which is better than running the job again.
    job = backend.enqueue(Job(task="t", run_at=T0))
    claimed = _claim(backend, now=T0, visibility_timeout=timedelta(seconds=1))
    backend.ack(claimed)
    assert backend.reap(now=T0 + timedelta(hours=1)) == 0
    stored = backend.get(job.id)
    assert stored is not None and stored.status is JobStatus.SUCCEEDED


# --- extending a claim (D047) -----------------------------------------------------


def test_extend_claim_moves_the_expiry_and_keeps_the_claim(backend: Backend) -> None:
    job = backend.enqueue(Job(task="t", run_at=T0, max_attempts=3))
    claimed = _claim(backend, now=T0, visibility_timeout=timedelta(minutes=1))

    later = T0 + timedelta(seconds=40)
    extended = backend.extend_claim(claimed, now=later, visibility_timeout=timedelta(minutes=1))

    # Only locked_until changed: same claim_id, status and attempts.
    assert extended == dataclasses.replace(claimed, locked_until=later + timedelta(minutes=1))
    assert backend.get(job.id) == extended
    # The job object claim() returned is still the claim's identity.
    backend.ack(claimed)
    acked = backend.get(job.id)
    assert acked is not None and acked.status is JobStatus.SUCCEEDED


def test_extend_claim_uses_the_default_timeout(backend: Backend) -> None:
    backend.enqueue(Job(task="t", run_at=T0))
    claimed = _claim(backend, now=T0, visibility_timeout=timedelta(seconds=1))
    extended = backend.extend_claim(claimed, now=T0)
    assert extended.locked_until == T0 + DEFAULT_VISIBILITY_TIMEOUT


def test_an_extended_claim_is_not_reaped_until_its_new_expiry(backend: Backend) -> None:
    job = backend.enqueue(Job(task="t", run_at=T0, max_attempts=3))
    claimed = _claim(backend, now=T0, visibility_timeout=timedelta(minutes=1))
    backend.extend_claim(
        claimed, now=T0 + timedelta(seconds=50), visibility_timeout=timedelta(minutes=1)
    )
    new_expiry = T0 + timedelta(seconds=110)

    # The original expiry passes without a reap taking the job...
    assert backend.reap(now=T0 + timedelta(minutes=1)) == 0
    still_running = backend.get(job.id)
    assert still_running is not None and still_running.status is JobStatus.RUNNING
    # ...and the new one, to the microsecond, is the same boundary as claim's.
    assert backend.reap(now=new_expiry - timedelta(microseconds=1)) == 0
    assert backend.reap(now=new_expiry) == 1


def test_extend_claim_never_moves_the_expiry_earlier(backend: Backend) -> None:
    backend.enqueue(Job(task="t", run_at=T0))
    claimed = _claim(backend, now=T0, visibility_timeout=timedelta(minutes=10))
    expiry = T0 + timedelta(minutes=10)

    # A shorter timeout, and a clock that stepped backwards: neither shortens the claim.
    shorter = backend.extend_claim(claimed, now=T0, visibility_timeout=timedelta(minutes=1))
    assert shorter.locked_until == expiry
    earlier = backend.extend_claim(
        claimed, now=T0 - timedelta(hours=1), visibility_timeout=timedelta(minutes=10)
    )
    assert earlier.locked_until == expiry
    assert backend.get(claimed.id) == claimed
    assert backend.reap(now=expiry - timedelta(microseconds=1)) == 0


def test_an_expired_claim_that_was_not_reaped_can_be_extended(backend: Backend) -> None:
    # As for ack (above): the rule is "the claim is current", not "the timeout
    # has not passed", so a slow worker's heartbeat that arrives before the
    # reaper does still keeps the job.
    job = backend.enqueue(Job(task="t", run_at=T0))
    claimed = _claim(backend, now=T0, visibility_timeout=timedelta(seconds=1))
    now = T0 + timedelta(minutes=5)
    extended = backend.extend_claim(claimed, now=now, visibility_timeout=timedelta(minutes=1))
    assert extended.locked_until == now + timedelta(minutes=1)
    assert backend.reap(now=now) == 0
    stored = backend.get(job.id)
    assert stored is not None and stored.status is JobStatus.RUNNING


def test_extend_claim_after_a_reap_or_a_reclaim_changes_nothing(backend: Backend) -> None:
    job = backend.enqueue(Job(task="t", run_at=T0, max_attempts=3))
    stale = _claim(backend, now=T0, visibility_timeout=timedelta(seconds=1))
    later = T0 + timedelta(minutes=1)

    assert backend.reap(now=later) == 1
    reaped = backend.get(job.id)
    with pytest.raises(ClaimLostError, match="not running under this claim"):
        backend.extend_claim(stale, now=later)
    assert backend.get(job.id) == reaped

    # Claimed again by another worker: the old claim must not extend the new one.
    current = _claim(backend, now=later, visibility_timeout=timedelta(seconds=5))
    with pytest.raises(ClaimLostError, match="not running under this claim"):
        backend.extend_claim(stale, now=later, visibility_timeout=timedelta(hours=1))
    assert backend.get(job.id) == current
    # The current claim can.
    extended = backend.extend_claim(current, now=later, visibility_timeout=timedelta(hours=1))
    assert extended.locked_until == later + timedelta(hours=1)


@pytest.mark.parametrize("op", ["ack", "fail"])
def test_extend_claim_after_the_job_was_finished_changes_nothing(backend: Backend, op: str) -> None:
    job = backend.enqueue(Job(task="t", run_at=T0, max_attempts=3))
    claimed = _claim(backend, now=T0)
    _finish(backend, op, claimed)
    finished = backend.get(job.id)
    with pytest.raises(ClaimLostError):
        backend.extend_claim(claimed, now=T0)
    assert backend.get(job.id) == finished


def test_extend_claim_needs_the_claim_id(backend: Backend) -> None:
    job = backend.enqueue(Job(task="t"))
    read_before = backend.get(job.id)
    assert read_before is not None
    claimed = _claim(backend)
    for wrong in (
        read_before,  # from before the claim: no claim_id
        dataclasses.replace(claimed, claim_id=None),
        dataclasses.replace(claimed, claim_id=uuid.uuid4()),
    ):
        with pytest.raises(ClaimLostError):
            backend.extend_claim(wrong)
    assert backend.get(job.id) == claimed


def test_extend_claim_of_an_unknown_job_raises_key_error(backend: Backend) -> None:
    ghost = Job(task="t", status=JobStatus.RUNNING, claim_id=uuid.uuid4())
    with pytest.raises(KeyError):
        backend.extend_claim(ghost)


def test_extend_claim_rejects_a_naive_now_and_a_timeout_that_is_not_positive(
    backend: Backend,
) -> None:
    backend.enqueue(Job(task="t", run_at=T0))
    claimed = _claim(backend, now=T0, visibility_timeout=timedelta(minutes=1))
    with pytest.raises(ValueError, match="timezone-aware"):
        backend.extend_claim(claimed, now=datetime(2030, 1, 1))
    for timeout in (timedelta(0), timedelta(seconds=-1)):
        with pytest.raises(ValueError, match="visibility_timeout must be positive"):
            backend.extend_claim(claimed, now=T0, visibility_timeout=timeout)
    assert backend.get(claimed.id) == claimed


def test_concurrent_extend_and_reap_on_expired_claims_have_exactly_one_winner(
    backend: Backend,
) -> None:
    # Heartbeats arrive just as the reaper looks at claims that have expired. For
    # each job either an extend came first (the claim is current again and the
    # reap leaves it) or the reap did (and every extend got ClaimLostError). Never
    # both, never neither.
    n, n_threads = 50, 2
    for i in range(n):
        backend.enqueue(Job(task=f"t{i}", run_at=T0, max_attempts=3))
    claimed = [_claim(backend, now=T0, visibility_timeout=timedelta(seconds=1)) for _ in range(n)]
    now = T0 + timedelta(minutes=1)

    extended: set[uuid.UUID] = set()
    reaped: list[int] = []
    failures: list[BaseException] = []
    lock = threading.Lock()
    extenders_done = threading.Event()
    start = threading.Barrier(2 * n_threads, timeout=30)

    def extender(jobs: list[Job]) -> None:
        try:
            start.wait()
            for job in jobs:
                try:
                    backend.extend_claim(job, now=now, visibility_timeout=timedelta(hours=1))
                except ClaimLostError:
                    continue
                with lock:
                    extended.add(job.id)
        except BaseException as exc:
            with lock:
                failures.append(exc)

    def reaper() -> None:
        try:
            start.wait()
            while not extenders_done.is_set():
                count = backend.reap(now=now)
                with lock:
                    reaped.append(count)
        except BaseException as exc:
            with lock:
                failures.append(exc)

    # Each extender takes every job, in opposite orders, so extenders also race each other.
    extender_threads = [
        threading.Thread(target=extender, args=(claimed,)),
        threading.Thread(target=extender, args=(claimed[::-1],)),
    ]
    reaper_threads = [threading.Thread(target=reaper) for _ in range(n_threads)]
    for t in extender_threads + reaper_threads:
        t.start()
    for t in extender_threads:
        t.join()
    extenders_done.set()
    for t in reaper_threads:
        t.join()
    reaped.append(backend.reap(now=now))

    if failures:
        raise failures[0]
    assert len(extended) + sum(reaped) == n
    for job in claimed:
        stored = backend.get(job.id)
        assert stored is not None
        if job.id in extended:
            assert (stored.status, stored.claim_id) == (JobStatus.RUNNING, job.claim_id)
            assert stored.locked_until == now + timedelta(hours=1)
        else:
            assert (stored.status, stored.last_error) == (JobStatus.QUEUED, CLAIM_EXPIRED_ERROR)


def test_concurrent_reaps_and_claims_never_double_claim(backend: Backend) -> None:
    # Claimers keep taking jobs with a claim that has already expired by the
    # reapers' clock, so reapers keep requeueing them while claims race on the
    # same rows. Every claim must be a distinct (job, attempt) pair, and every
    # claim must be reaped exactly once: none lost, none reaped twice.
    n_jobs, n_claimers, n_reapers, claims_each = 50, 4, 4, 100
    jobs = [
        backend.enqueue(Job(task=f"t{i}", run_at=T0, max_attempts=10_000)) for i in range(n_jobs)
    ]
    reap_now = T0 + timedelta(hours=1)

    claims: list[tuple[uuid.UUID, int]] = []
    reaped: list[int] = []
    failures: list[BaseException] = []
    lock = threading.Lock()
    claimers_done = threading.Event()
    start = threading.Barrier(n_claimers + n_reapers, timeout=30)

    def claimer() -> None:
        try:
            start.wait()
            for _ in range(claims_each):
                job = backend.claim(now=T0, visibility_timeout=timedelta(seconds=1))
                if job is not None:
                    with lock:
                        claims.append((job.id, job.attempts))
        except BaseException as exc:
            with lock:
                failures.append(exc)

    def reaper() -> None:
        try:
            start.wait()
            while not claimers_done.is_set():
                count = backend.reap(now=reap_now)
                with lock:
                    reaped.append(count)
        except BaseException as exc:
            with lock:
                failures.append(exc)

    claimer_threads = [threading.Thread(target=claimer) for _ in range(n_claimers)]
    reaper_threads = [threading.Thread(target=reaper) for _ in range(n_reapers)]
    for t in claimer_threads + reaper_threads:
        t.start()
    for t in claimer_threads:
        t.join()
    claimers_done.set()
    for t in reaper_threads:
        t.join()
    reaped.append(backend.reap(now=reap_now))  # whatever is still claimed

    if failures:
        raise failures[0]
    assert len(claims) == len(set(claims)), "a job was handed out twice for one attempt"
    assert sum(reaped) == len(claims)
    for job in jobs:
        stored = backend.get(job.id)
        assert stored is not None and stored.status is JobStatus.QUEUED
        attempts = sorted(a for job_id, a in claims if job_id == job.id)
        # Attempts 1..n, each exactly once, and the stored count agrees.
        assert attempts == list(range(1, stored.attempts + 1))


@pytest.mark.parametrize("op", ["ack", "fail"])
def test_concurrent_finish_and_reap_on_expired_claims_have_exactly_one_winner(
    backend: Backend, op: str
) -> None:
    # Slow workers finish jobs just as the reaper expires their claims. For
    # each job exactly one side wins: the worker's result (and the reap left
    # the job alone), or the reap (and the worker got ClaimLostError). Never
    # both, never neither.
    n, n_threads = 50, 2
    for i in range(n):
        backend.enqueue(Job(task=f"t{i}", run_at=T0, max_attempts=1))
    claimed = [_claim(backend, now=T0, visibility_timeout=timedelta(seconds=1)) for _ in range(n)]

    finished: list[uuid.UUID] = []
    reaped: list[int] = []
    failures: list[BaseException] = []
    lock = threading.Lock()
    finishers_done = threading.Event()
    start = threading.Barrier(2 * n_threads, timeout=30)

    def finisher(jobs: list[Job]) -> None:
        try:
            start.wait()
            for job in jobs:
                try:
                    _finish(backend, op, job)
                except ClaimLostError:
                    continue
                with lock:
                    finished.append(job.id)
        except BaseException as exc:
            with lock:
                failures.append(exc)

    def reaper() -> None:
        try:
            start.wait()
            while not finishers_done.is_set():
                count = backend.reap(now=T0 + timedelta(hours=1))
                with lock:
                    reaped.append(count)
        except BaseException as exc:
            with lock:
                failures.append(exc)

    # Each finisher takes every job, in opposite orders, so finishers also
    # race each other.
    finisher_threads = [
        threading.Thread(target=finisher, args=(claimed,)),
        threading.Thread(target=finisher, args=(claimed[::-1],)),
    ]
    reaper_threads = [threading.Thread(target=reaper) for _ in range(n_threads)]
    for t in finisher_threads + reaper_threads:
        t.start()
    for t in finisher_threads:
        t.join()
    finishers_done.set()
    for t in reaper_threads:
        t.join()
    reaped.append(backend.reap(now=T0 + timedelta(hours=1)))

    if failures:
        raise failures[0]
    assert len(finished) == len(set(finished)), "a claim was finished twice"
    assert len(finished) + sum(reaped) == n
    by_worker = {"ack": (JobStatus.SUCCEEDED, None), "fail": (JobStatus.DEAD, "boom")}[op]
    for job in claimed:
        stored = backend.get(job.id)
        assert stored is not None
        if job.id in finished:
            assert (stored.status, stored.last_error) == by_worker
        else:
            assert (stored.status, stored.last_error) == (JobStatus.DEAD, CLAIM_EXPIRED_ERROR)


# --- idempotency keys (DECISIONS.md D014) ------------------------------------


def test_enqueue_with_a_used_key_returns_the_existing_job_unchanged(backend: Backend) -> None:
    first = backend.enqueue(Job(task="charge", payload={"cents": 100}, idempotency_key="order-1"))
    # Everything but the key and queue differs, and none of it is used.
    second = Job(task="refund", payload={"cents": 5}, max_attempts=9, idempotency_key="order-1")
    result = backend.enqueue(second)
    assert result == first
    assert result.id != second.id
    assert backend.get(second.id) is None
    assert backend.get(first.id) == first
    # Only the first job is in the queue.
    assert _claim(backend).id == first.id
    assert backend.claim() is None


def test_a_used_key_returns_the_job_as_it_is_now(backend: Backend) -> None:
    # Not as it was enqueued: here it has been claimed since.
    backend.enqueue(Job(task="t", idempotency_key="k"))
    claimed = _claim(backend)
    result = backend.enqueue(Job(task="t", idempotency_key="k"))
    assert result == backend.get(claimed.id)
    assert (result.status, result.attempts, result.claim_id) == (
        JobStatus.RUNNING,
        1,
        claimed.claim_id,
    )


@pytest.mark.parametrize("outcome", [JobStatus.SUCCEEDED, JobStatus.DEAD])
def test_a_finished_job_still_holds_its_key(backend: Backend, outcome: JobStatus) -> None:
    backend.enqueue(Job(task="t", max_attempts=1, idempotency_key="k"))
    claimed = _claim(backend)
    if outcome is JobStatus.SUCCEEDED:
        backend.ack(claimed)
    else:
        backend.fail(claimed, "boom")
    result = backend.enqueue(Job(task="t", idempotency_key="k"))
    assert (result.id, result.status) == (claimed.id, outcome)
    # Nothing new to run.
    assert backend.claim() is None


def test_re_enqueuing_the_same_keyed_job_returns_it_and_stores_it_once(backend: Backend) -> None:
    # What a retry wrapper around enqueue does: the same Job object, so the
    # same id as well as the same key. Not a duplicate-id error.
    job = Job(task="t", idempotency_key="k")
    assert backend.enqueue(job) is job
    again = backend.enqueue(job)
    assert again == job and again is not job
    assert _claim(backend).id == job.id
    assert backend.claim() is None


def test_the_same_key_in_different_queues_makes_different_jobs(backend: Backend) -> None:
    a = backend.enqueue(Job(task="t", queue="a", idempotency_key="k"))
    b = backend.enqueue(Job(task="t", queue="b", idempotency_key="k"))
    assert a.id != b.id
    assert _claim(backend, "a").id == a.id
    assert _claim(backend, "b").id == b.id


def test_jobs_without_a_key_never_collide(backend: Backend) -> None:
    jobs = [backend.enqueue(Job(task="t")) for _ in range(3)]
    assert len({j.id for j in jobs}) == 3
    assert {_claim(backend).id for _ in jobs} == {j.id for j in jobs}


def test_a_job_with_a_key_does_not_match_one_without(backend: Backend) -> None:
    plain = backend.enqueue(Job(task="t"))
    keyed = backend.enqueue(Job(task="t", idempotency_key="k"))
    assert keyed.id != plain.id


def test_the_longest_key_in_any_script_round_trips(backend: Backend) -> None:
    # 255 four-byte characters, the widest key Job accepts.
    key = "\N{KEY}" * MAX_IDEMPOTENCY_KEY_LENGTH
    first = backend.enqueue(Job(task="t", idempotency_key=key))
    assert backend.get(first.id) == first
    assert backend.enqueue(Job(task="t", idempotency_key=key)).id == first.id


@pytest.mark.parametrize("same_job", [False, True], ids=["new_job_each", "same_job_object"])
def test_concurrent_enqueues_with_one_key_store_one_job(backend: Backend, same_job: bool) -> None:
    # On Postgres every enqueue opens its own connection, so these are
    # n_threads sessions inserting the same key at the same moment. With
    # same_job, every thread enqueues one shared Job per key (a retried call),
    # so the id collides as well as the key.
    n_threads, rounds = 8, 20
    shared = [Job(task="t", idempotency_key=f"k{i}") for i in range(rounds)]
    results: list[Job] = []
    failures: list[BaseException] = []
    lock = threading.Lock()
    start = threading.Barrier(n_threads, timeout=30)

    def producer() -> None:
        try:
            for i in range(rounds):
                start.wait()
                mine = shared[i] if same_job else Job(task="t", idempotency_key=f"k{i}")
                job = backend.enqueue(mine)
                with lock:
                    results.append(job)
        except BaseException as exc:
            with lock:
                failures.append(exc)

    threads = [threading.Thread(target=producer) for _ in range(n_threads)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    if failures:
        raise failures[0]
    # Every producer of key k{i} got the same job back...
    by_key: dict[str | None, set[uuid.UUID]] = {}
    for job in results:
        by_key.setdefault(job.idempotency_key, set()).add(job.id)
    assert len(results) == n_threads * rounds
    assert {k: len(ids) for k, ids in by_key.items()} == {f"k{i}": 1 for i in range(rounds)}
    # ...and that is the only job stored for it.
    claimed = []
    while (job := backend.claim()) is not None:
        claimed.append(job.id)
    assert sorted(claimed) == sorted(ids.pop() for ids in by_key.values())


@pytest.mark.parametrize(
    "kwargs",
    [
        {"task": ""},
        {"task": "a\x00b"},
        {"task": "a\ud800b"},
        {"task": "x", "queue": "a\x00b"},
        {"task": "x", "queue": "a\udcffb"},
        {"task": "x", "max_attempts": 0},
        {"task": "x", "run_at": datetime(2030, 1, 1)},
        {"task": "x", "created_at": datetime(2030, 1, 1)},
        {"task": "x", "locked_until": datetime(2030, 1, 1)},
        {"task": "x", "idempotency_key": ""},
        {"task": "x", "idempotency_key": "k" * (MAX_IDEMPOTENCY_KEY_LENGTH + 1)},
        {"task": "x", "idempotency_key": "a\x00b"},
        {"task": "x", "idempotency_key": "a\ud800b"},
        {"task": "x", "priority": MAX_PRIORITY + 1},
        {"task": "x", "priority": MIN_PRIORITY - 1},
        {"task": "x", "max_attempts": MAX_ATTEMPTS_LIMIT + 1},
        {"task": "x", "queue": "q" * (MAX_QUEUE_LENGTH + 1)},
        {"task": "x", "priority": True},
        {"task": "x", "priority": 1.5},
    ],
    ids=[
        "empty_task",
        "nul_in_task",
        "lone_surrogate_in_task",
        "nul_in_queue",
        "lone_surrogate_in_queue",
        "zero_max_attempts",
        "naive_run_at",
        "naive_created_at",
        "naive_locked_until",
        "empty_idempotency_key",
        "too_long_idempotency_key",
        "nul_in_idempotency_key",
        "lone_surrogate_in_idempotency_key",
        "priority_above_the_integer_range",
        "priority_below_the_integer_range",
        "max_attempts_above_the_integer_range",
        "too_long_queue",
        "bool_priority",
        "float_priority",
    ],
)
def test_job_validation(kwargs: dict[str, object]) -> None:
    with pytest.raises(ValueError):
        Job(**kwargs)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("field", "bad"),
    [
        ("queue", "q" * (MAX_QUEUE_LENGTH + 1)),
        ("max_attempts", MAX_ATTEMPTS_LIMIT + 1),
        ("max_attempts", 0),
    ],
    ids=["queue_length", "max_attempts_above", "max_attempts_zero"],
)
def test_a_limit_postgres_enforces_is_refused_by_name(field: str, bad: object) -> None:
    with pytest.raises(ValueError, match=field):
        Job(**{"task": "t", field: bad})  # type: ignore[arg-type]


@pytest.mark.parametrize("field", ["task", "queue", "idempotency_key"])
@pytest.mark.parametrize("bad", ["a\x00b", "\x00", "a\ud800b", "\udcff"], ids=repr)
def test_a_text_field_postgres_cannot_store_is_refused_by_name(field: str, bad: str) -> None:
    """The message says which field, so a caller with several text arguments can tell."""
    with pytest.raises(ValueError, match=field):
        Job(**{"task": "t", field: bad})  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "text",
    [
        "tab\there",
        "line\nbreak",
        "caf\u00e9",
        "\u65e5\u672c\u8a9e",
        "rocket \U0001f680",
        " ",
        "\x01",
        # The code points on either side of the surrogate block, and the last one.
        "\ud7ff",
        "\ue000",
        "\U0010ffff",
    ],
    ids=repr,
)
def test_task_and_queue_names_that_are_storable_round_trip(backend: Backend, text: str) -> None:
    """What `Job` accepts, every backend stores and returns unchanged."""
    task, queue = f"task-{text}", f"queue-{text}"  # different values, so a swap would show
    stored = backend.enqueue(Job(task=task, queue=queue))
    assert (stored.task, stored.queue) == (task, queue)
    fetched = backend.get(stored.id)
    assert fetched is not None
    assert (fetched.task, fetched.queue) == (task, queue)
    claimed = backend.claim(queue)
    assert claimed is not None
    assert (claimed.id, claimed.task, claimed.queue) == (stored.id, task, queue)


# --- dead-letter listing and re-drive (D015) -----------------------------------------


def _kill(backend: Backend, **job_kwargs: Any) -> Job:
    """Enqueue a job with one attempt, claim it and fail it: it ends DEAD."""
    queue = job_kwargs.get("queue", "default")
    job = backend.enqueue(Job(max_attempts=1, **{"task": "t", **job_kwargs}))
    claimed = _claim(backend, queue)
    assert claimed.id == job.id
    dead = backend.fail(claimed, f"boom {job.id}")
    assert dead.status is JobStatus.DEAD
    return dead


def test_list_dead_is_empty_without_dead_jobs(backend: Backend) -> None:
    assert backend.list_dead() == []


def test_list_dead_returns_only_dead_jobs_as_stored(backend: Backend) -> None:
    dead = _kill(backend, task="dead_one")
    backend.enqueue(Job(task="queued"))  # QUEUED, not claimed yet
    backend.enqueue(Job(task="running"))
    running = _claim(backend)
    backend.enqueue(Job(task="done"))
    backend.ack(_claim(backend))
    assert running.status is JobStatus.RUNNING

    assert backend.list_dead() == [dead]


def test_list_dead_is_newest_first(backend: Backend) -> None:
    first, second, third = (_kill(backend, task=f"t{i}") for i in range(3))
    assert [j.id for j in backend.list_dead()] == [third.id, second.id, first.id]


def test_list_dead_orders_by_when_a_job_died_not_when_it_was_created(backend: Backend) -> None:
    # `old` is created first but dies last, so it is the newest dead job.
    old = backend.enqueue(Job(task="old", max_attempts=1))
    claimed = _claim(backend)
    assert claimed.id == old.id
    newer = _kill(backend, task="newer")
    backend.fail(claimed, "late")
    assert [j.id for j in backend.list_dead()] == [old.id, newer.id]


def test_list_dead_orders_a_reap_batch_by_id(backend: Backend) -> None:
    # Jobs reaped by one call died at the same moment; their order must still
    # be the same in every backend, so it falls back to the id.
    t0 = _now()
    ids = [backend.enqueue(Job(task=f"t{i}", max_attempts=1, run_at=t0)).id for i in range(5)]
    for _ in ids:
        _claim(backend, now=t0, visibility_timeout=timedelta(seconds=1))
    assert backend.reap(now=t0 + timedelta(seconds=1)) == len(ids)
    assert [j.id for j in backend.list_dead()] == sorted(ids)


def test_list_dead_filters_by_queue(backend: Backend) -> None:
    a = _kill(backend, queue="a")
    b = _kill(backend, queue="b")
    default = _kill(backend)
    assert [j.id for j in backend.list_dead("a")] == [a.id]
    assert [j.id for j in backend.list_dead("b")] == [b.id]
    assert [j.id for j in backend.list_dead()] == [default.id, b.id, a.id]
    assert backend.list_dead("other") == []


def test_list_dead_limit_keeps_the_newest(backend: Backend) -> None:
    dead = [_kill(backend, task=f"t{i}") for i in range(5)]
    assert [j.id for j in backend.list_dead(limit=2)] == [dead[4].id, dead[3].id]
    assert len(backend.list_dead(limit=100)) == 5
    # The default limit is 100.
    assert len(backend.list_dead()) == 5


@pytest.mark.parametrize("limit", [0, -1])
def test_list_dead_rejects_a_limit_below_one(backend: Backend, limit: int) -> None:
    with pytest.raises(ValueError, match="limit"):
        backend.list_dead(limit=limit)


def test_a_job_stored_as_dead_is_listed(backend: Backend) -> None:
    job = backend.enqueue(Job(task="t", status=JobStatus.DEAD, attempts=3, last_error="x"))
    assert backend.list_dead() == [job]


def test_a_dead_job_leaves_the_list_when_it_is_redriven(backend: Backend) -> None:
    keep = _kill(backend, task="keep")
    gone = _kill(backend, task="gone")
    backend.redrive(gone.id)
    assert [j.id for j in backend.list_dead()] == [keep.id]


def test_redrive_requeues_with_fresh_attempts_and_keeps_the_error(backend: Backend) -> None:
    job = backend.enqueue(
        Job(
            task="t",
            payload={"n": 1},
            queue="q",
            max_attempts=2,
            idempotency_key="k",
        )
    )
    backend.fail(_claim(backend, "q"), "first")
    backend.fail(_claim(backend, "q"), "second")
    dead = backend.get(job.id)
    assert dead is not None and dead.status is JobStatus.DEAD and dead.attempts == 2

    t0 = datetime(2031, 1, 1, tzinfo=UTC)
    redriven = backend.redrive(job.id, now=t0)

    assert redriven == dataclasses.replace(dead, status=JobStatus.QUEUED, attempts=0, run_at=t0)
    assert redriven.last_error == "second"
    assert (redriven.claim_id, redriven.locked_until) == (None, None)
    assert backend.get(job.id) == redriven


def test_a_redriven_job_is_due_at_now_and_gets_a_full_set_of_attempts(backend: Backend) -> None:
    job = _kill(backend)
    t0 = datetime(2031, 1, 1, tzinfo=UTC)
    backend.redrive(job.id, now=t0)

    assert backend.claim(now=t0 - timedelta(microseconds=1)) is None
    claimed = _claim(backend, now=t0)
    assert (claimed.id, claimed.attempts) == (job.id, 1)


def test_a_redriven_job_can_use_all_its_attempts_and_die_again(backend: Backend) -> None:
    job = backend.enqueue(Job(task="t", max_attempts=2))
    for _ in range(2):
        backend.fail(_claim(backend), "boom")
    backend.redrive(job.id)
    assert backend.fail(_claim(backend), "again").status is JobStatus.QUEUED
    last = backend.fail(_claim(backend), "again, again")
    assert (last.status, last.attempts) == (JobStatus.DEAD, 2)
    assert [j.id for j in backend.list_dead()] == [job.id]


def test_redrive_defaults_to_the_current_time(backend: Backend) -> None:
    job = _kill(backend)
    before = _now()
    redriven = backend.redrive(job.id)
    assert before <= redriven.run_at <= _now()
    assert _claim(backend).id == job.id


def test_a_redriven_job_keeps_its_idempotency_key(backend: Backend) -> None:
    job = _kill(backend, idempotency_key="once")
    backend.redrive(job.id)
    again = backend.enqueue(Job(task="other", idempotency_key="once"))
    assert again.id == job.id


def test_the_old_claim_of_a_redriven_job_cannot_finish_it(backend: Backend) -> None:
    # Re-driving resets `attempts`, so a claim cannot be told from an older one
    # by its attempt number: the claim id must do it (D013).
    backend.enqueue(Job(task="t", max_attempts=1))
    old = _claim(backend)
    backend.fail(old, "boom")
    backend.redrive(old.id)
    new = _claim(backend)
    assert (new.attempts, old.attempts) == (1, 1)
    for finish in (backend.ack, lambda j: backend.fail(j, "late")):
        with pytest.raises(ClaimLostError):
            finish(old)
    stored = backend.get(old.id)
    assert stored is not None and stored.status is JobStatus.RUNNING
    backend.ack(new)


def test_redrive_unknown_job_raises_key_error(backend: Backend) -> None:
    with pytest.raises(KeyError):
        backend.redrive(uuid.uuid4())


@pytest.mark.parametrize("status", [JobStatus.QUEUED, JobStatus.RUNNING, JobStatus.SUCCEEDED])
def test_redrive_requires_a_dead_job_and_changes_nothing(
    backend: Backend, status: JobStatus
) -> None:
    claim_id = uuid.uuid4() if status is JobStatus.RUNNING else None
    locked_until = _FAR_FUTURE if status is JobStatus.RUNNING else None
    job = backend.enqueue(
        Job(
            task="t",
            status=status,
            attempts=2,
            last_error="old",
            claim_id=claim_id,
            locked_until=locked_until,
        )
    )
    with pytest.raises(NotDeadError):
        backend.redrive(job.id, now=_FAR_FUTURE)
    assert backend.get(job.id) == job


def test_not_dead_error_is_a_value_error() -> None:
    # The Backend contract says ValueError; callers that catch it keep working.
    assert issubclass(NotDeadError, ValueError)
    assert not issubclass(NotDeadError, ClaimLostError)


def test_redrive_rejects_a_naive_now_and_changes_nothing(backend: Backend) -> None:
    job = _kill(backend)
    with pytest.raises(ValueError, match="timezone-aware") as excinfo:
        backend.redrive(job.id, now=datetime(2031, 1, 1))
    assert not isinstance(excinfo.value, NotDeadError)
    assert backend.get(job.id) == job
    # Checked before the job is looked up, so it applies to unknown ids too.
    with pytest.raises(ValueError, match="timezone-aware"):
        backend.redrive(uuid.uuid4(), now=datetime(2031, 1, 1))


def test_a_job_can_only_be_redriven_once_until_it_dies_again(backend: Backend) -> None:
    job = _kill(backend)
    backend.redrive(job.id)
    with pytest.raises(NotDeadError):
        backend.redrive(job.id)


def test_concurrent_redrives_of_one_job_have_exactly_one_winner(backend: Backend) -> None:
    # Several threads re-drive each dead job at once. Exactly one call per job
    # may succeed and every other must raise NotDeadError; the job ends QUEUED
    # with a fresh set of attempts, not overwritten by a loser.
    n, n_threads = 40, 4
    jobs = [_kill(backend, task=f"t{i}") for i in range(n)]

    wins: dict[uuid.UUID, int] = {job.id: 0 for job in jobs}
    failures: list[BaseException] = []
    lock = threading.Lock()
    start = threading.Barrier(n_threads, timeout=30)

    def worker() -> None:
        try:
            start.wait()
            for job in jobs:
                try:
                    backend.redrive(job.id)
                except NotDeadError:
                    continue
                with lock:
                    wins[job.id] += 1
        except BaseException as exc:
            with lock:
                failures.append(exc)

    threads = [threading.Thread(target=worker) for _ in range(n_threads)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    if failures:
        raise failures[0]
    for job in jobs:
        assert wins[job.id] == 1, (job.id, wins[job.id])
        stored = backend.get(job.id)
        assert stored is not None
        assert (stored.status, stored.attempts) == (JobStatus.QUEUED, 0)
    assert backend.list_dead() == []


def test_concurrent_redrive_and_claim_never_lose_or_double_a_job(backend: Backend) -> None:
    # Redrivers feed dead jobs back while claimers take them. Every job is
    # re-driven once and claimed once: none is lost, none is claimed twice.
    n, n_claimers = 60, 3
    jobs = [_kill(backend, task=f"t{i}") for i in range(n)]
    claimed: list[uuid.UUID] = []
    failures: list[BaseException] = []
    lock = threading.Lock()
    done_redriving = threading.Event()
    start = threading.Barrier(n_claimers + 1, timeout=30)

    def redriver() -> None:
        try:
            start.wait()
            for job in jobs:
                backend.redrive(job.id)
        except BaseException as exc:
            with lock:
                failures.append(exc)
        finally:
            done_redriving.set()

    def claimer() -> None:
        try:
            start.wait()
            while True:
                # Read the flag first: a claim that starts after the last
                # re-drive finished and finds nothing means nothing is left
                # (jobs another claimer holds locked are that claimer's).
                finished = done_redriving.is_set()
                job = backend.claim()
                if job is not None:
                    with lock:
                        claimed.append(job.id)
                elif finished:
                    return
        except BaseException as exc:
            with lock:
                failures.append(exc)

    threads = [threading.Thread(target=redriver)] + [
        threading.Thread(target=claimer) for _ in range(n_claimers)
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    if failures:
        raise failures[0]
    assert sorted(claimed) == sorted(job.id for job in jobs)


# --- bulk re-drive (D039) ------------------------------------------------------------


def test_redrive_dead_requeues_each_job_as_redrive_does(backend: Backend) -> None:
    dead = [
        _kill(backend, task="a", payload={"n": 1}, priority=3, idempotency_key="k"),
        _kill(backend, task="b"),
    ]
    t0 = datetime(2031, 1, 1, tzinfo=UTC)

    assert backend.redrive_dead(now=t0) == 2

    for job in dead:
        expected = dataclasses.replace(job, status=JobStatus.QUEUED, attempts=0, run_at=t0)
        assert backend.get(job.id) == expected
    assert backend.list_dead() == []


def test_redrive_dead_leaves_jobs_that_are_not_dead_alone(backend: Backend) -> None:
    assert backend.redrive_dead() == 0
    backend.enqueue(Job(task="done"))
    done = _claim(backend)
    backend.ack(done)
    backend.enqueue(Job(task="running"))
    running = _claim(backend)
    queued = backend.enqueue(Job(task="queued", run_at=_FAR_FUTURE, attempts=1))
    before = [backend.get(j.id) for j in (done, running, queued)]

    assert backend.redrive_dead() == 0

    assert [backend.get(j.id) for j in (done, running, queued)] == before


def test_redrive_dead_takes_the_newest_up_to_the_limit(backend: Backend) -> None:
    # `old` is created first but dies last, so it is the newest dead job.
    old = backend.enqueue(Job(task="old", max_attempts=1))
    claimed = _claim(backend)
    first, second = _kill(backend, task="first"), _kill(backend, task="second")
    backend.fail(claimed, "late")

    assert backend.redrive_dead(limit=2) == 2

    assert [j.id for j in backend.list_dead()] == [first.id]
    assert backend.redrive_dead(limit=2) == 1
    assert {j.id for j in (old, first, second)} == {_claim(backend).id for _ in range(3)}


def test_redrive_dead_splits_a_reap_batch_by_id(backend: Backend) -> None:
    t0 = _now()
    ids = [backend.enqueue(Job(task=f"t{i}", max_attempts=1, run_at=t0)).id for i in range(5)]
    for _ in ids:
        _claim(backend, now=t0, visibility_timeout=timedelta(seconds=1))
    assert backend.reap(now=t0 + timedelta(seconds=1)) == len(ids)

    assert backend.redrive_dead(limit=2) == 2

    assert [j.id for j in backend.list_dead()] == sorted(ids)[2:]


def test_redrive_dead_defaults_to_100_jobs(backend: Backend) -> None:
    for i in range(101):
        backend.enqueue(Job(task=f"t{i}", status=JobStatus.DEAD))
    assert backend.redrive_dead() == 100
    assert backend.redrive_dead() == 1


def test_redrive_dead_can_be_limited_to_one_queue(backend: Backend) -> None:
    a = _kill(backend, queue="a")
    b = _kill(backend, queue="b")
    unnamed = backend.enqueue(Job(task="t", queue="", status=JobStatus.DEAD))

    assert backend.redrive_dead("other") == 0
    # The empty string names a queue; only None means every queue.
    assert backend.redrive_dead("") == 1
    assert backend.redrive_dead("a") == 1

    assert [j.id for j in backend.list_dead()] == [b.id]
    assert backend.redrive_dead(None) == 1
    for job in (a, b, unnamed):
        stored = backend.get(job.id)
        assert stored is not None and stored.status is JobStatus.QUEUED


def test_redrive_dead_counts_the_limit_within_the_queue(backend: Backend) -> None:
    _kill(backend, queue="a")
    b = _kill(backend, queue="b")  # newer, in another queue

    assert backend.redrive_dead("a", limit=1) == 1

    assert [j.id for j in backend.list_dead()] == [b.id]


def test_redrive_dead_makes_jobs_due_at_now_in_priority_then_creation_order(
    backend: Backend,
) -> None:
    created = datetime(2030, 1, 1, tzinfo=UTC)
    for task, priority, age in (("newer", 0, 1), ("urgent", 1, 0), ("older", 0, 2)):
        backend.enqueue(
            Job(
                task=task,
                priority=priority,
                status=JobStatus.DEAD,
                created_at=created - timedelta(hours=age),
            )
        )
    t0 = datetime(2031, 1, 1, tzinfo=UTC)
    assert backend.redrive_dead(now=t0) == 3

    assert backend.claim(now=t0 - timedelta(microseconds=1)) is None
    assert [_claim(backend, now=t0).task for _ in range(3)] == ["urgent", "older", "newer"]


def test_redrive_dead_defaults_to_the_current_time(backend: Backend) -> None:
    job = _kill(backend)
    before = _now()
    assert backend.redrive_dead() == 1
    claimed = _claim(backend)
    assert claimed.id == job.id
    assert before <= claimed.run_at <= _now()


@pytest.mark.parametrize("limit", [0, -1])
def test_redrive_dead_rejects_a_limit_below_one(backend: Backend, limit: int) -> None:
    job = _kill(backend)
    with pytest.raises(ValueError, match="limit"):
        backend.redrive_dead(limit=limit)
    assert backend.get(job.id) == job


def test_redrive_dead_rejects_a_naive_now_and_changes_nothing(backend: Backend) -> None:
    # Checked before looking for jobs, so it applies with nothing to re-drive too.
    with pytest.raises(ValueError, match="timezone-aware"):
        backend.redrive_dead(now=datetime(2031, 1, 1))
    job = _kill(backend)
    with pytest.raises(ValueError, match="timezone-aware"):
        backend.redrive_dead(now=datetime(2031, 1, 1))
    assert backend.get(job.id) == job


@pytest.mark.parametrize("single_redrivers", [0, 2], ids=["bulk_only", "with_single_redrives"])
def test_concurrent_redrives_in_bulk_redrive_each_job_exactly_once(
    backend: Backend, single_redrivers: int
) -> None:
    # Bulk callers, and in one case callers of `redrive`, all work on the same
    # dead jobs. If two of them re-drove one job, the successes would add up to
    # more than the number of jobs.
    n, n_bulk, limit = 120, 4, 7
    jobs = [_kill(backend, task=f"t{i}") for i in range(n)]
    counts: list[int] = []
    failures: list[BaseException] = []
    lock = threading.Lock()
    start = threading.Barrier(n_bulk + single_redrivers, timeout=30)

    def bulk() -> None:
        try:
            start.wait()
            while count := backend.redrive_dead(limit=limit):
                with lock:
                    counts.append(count)
        except BaseException as exc:
            with lock:
                failures.append(exc)

    def single() -> None:
        try:
            start.wait()
            for job in jobs:  # oldest first, from the other end than the bulk callers
                try:
                    backend.redrive(job.id)
                except NotDeadError:
                    continue
                with lock:
                    counts.append(1)
        except BaseException as exc:
            with lock:
                failures.append(exc)

    targets = [bulk] * n_bulk + [single] * single_redrivers
    threads = [threading.Thread(target=target) for target in targets]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    if failures:
        raise failures[0]
    assert sum(counts) == n
    assert max(counts) <= limit
    for job in jobs:
        stored = backend.get(job.id)
        assert stored is not None
        assert (stored.status, stored.attempts) == (JobStatus.QUEUED, 0)


# --- queue statistics (D029) ---------------------------------------------------------


def _counts(
    queued: int = 0, running: int = 0, succeeded: int = 0, dead: int = 0
) -> dict[JobStatus, int]:
    return {
        JobStatus.QUEUED: queued,
        JobStatus.RUNNING: running,
        JobStatus.SUCCEEDED: succeeded,
        JobStatus.DEAD: dead,
    }


def test_stats_of_an_empty_backend_is_empty(backend: Backend) -> None:
    assert backend.stats() == {}
    assert backend.stats("default") == {}


def test_stats_follow_a_job_through_its_lifecycle(backend: Backend) -> None:
    t0 = datetime(2030, 1, 1, tzinfo=UTC)
    job = backend.enqueue(Job(task="t", max_attempts=2, run_at=t0))
    assert backend.stats() == {"default": _counts(queued=1)}

    claimed = _claim(backend, now=t0)
    assert backend.stats() == {"default": _counts(running=1)}

    # Waiting out a backoff is still QUEUED, though not due.
    backend.fail(claimed, "boom", retry_at=t0 + timedelta(hours=1))
    assert backend.claim(now=t0) is None
    assert backend.stats() == {"default": _counts(queued=1)}

    claimed = _claim(backend, now=t0 + timedelta(hours=1))
    backend.fail(claimed, "boom again")
    assert backend.stats() == {"default": _counts(dead=1)}

    backend.redrive(job.id, now=t0)
    assert backend.stats() == {"default": _counts(queued=1)}

    backend.ack(_claim(backend, now=t0))
    assert backend.stats() == {"default": _counts(succeeded=1)}


def test_stats_count_an_expired_claim_as_running_until_it_is_reaped(backend: Backend) -> None:
    t0 = datetime(2030, 1, 1, tzinfo=UTC)
    backend.enqueue(Job(task="t", run_at=t0))
    _claim(backend, now=t0, visibility_timeout=timedelta(seconds=1))
    # Long past the claim's expiry on any clock stats could use: only reap moves it.
    assert backend.stats() == {"default": _counts(running=1)}
    assert backend.reap(now=t0 + timedelta(seconds=1)) == 1
    assert backend.stats() == {"default": _counts(queued=1)}


def test_stats_count_each_queue_separately(backend: Backend) -> None:
    for queue, n in (("mail", 3), ("images", 2), ("", 1)):
        for _ in range(n):
            backend.enqueue(Job(task="t", queue=queue))
    backend.ack(_claim(backend, "mail"))
    _claim(backend, "images")
    _kill(backend, queue="reports")

    stats = backend.stats()
    assert stats == {
        "": _counts(queued=1),
        "images": _counts(queued=1, running=1),
        "mail": _counts(queued=2, succeeded=1),
        "reports": _counts(dead=1),
    }
    assert list(stats) == ["", "images", "mail", "reports"]
    for queue, counts in stats.items():
        assert backend.stats(queue) == {queue: counts}  # "" is a queue, not "all queues"
        assert list(counts) == list(JobStatus)
        assert all(isinstance(status, JobStatus) for status in counts)
    assert backend.stats("no-such-queue") == {}


def test_stats_leave_out_a_queue_with_a_rate_limit_and_no_jobs(backend: Backend) -> None:
    backend.set_rate_limit("mail", RateLimit(rate=1, burst=1))
    assert backend.stats() == {}
    assert backend.stats("mail") == {}


def test_stats_count_every_job_once_while_workers_move_them(backend: Backend) -> None:
    # Workers keep moving jobs between queued and running while this thread reads
    # statistics. Each reading is one snapshot, so it adds up to every job:
    # counting status by status would miss or double-count the ones that moved.
    n_jobs, n_workers, min_readings, min_moves = 120, 4, 50, 200
    for _ in range(n_jobs):
        backend.enqueue(Job(task="t", max_attempts=1_000_000))
    moves: list[None] = []
    failures: list[BaseException] = []
    stop = threading.Event()

    def worker() -> None:
        try:
            while not stop.is_set():
                if (job := backend.claim()) is not None:
                    backend.fail(job, "again")  # queued again, so work never runs out
                    moves.append(None)
        except BaseException as exc:
            failures.append(exc)
            stop.set()

    threads = [threading.Thread(target=worker) for _ in range(n_workers)]
    for t in threads:
        t.start()
    totals: list[int] = []
    try:
        # Read until the workers have moved jobs, however late they get going.
        while not stop.is_set() and (len(totals) < min_readings or len(moves) < min_moves):
            totals.append(sum(backend.stats()["default"].values()))
    finally:
        stop.set()
        for t in threads:
            t.join()

    if failures:
        raise failures[0]
    assert len(totals) >= min_readings
    assert totals == [n_jobs] * len(totals)


# --- priorities (D020) ---------------------------------------------------------------


def test_priority_defaults_to_zero() -> None:
    assert Job(task="t").priority == 0


@pytest.mark.parametrize("priority", [MIN_PRIORITY, -1, 0, 1, MAX_PRIORITY])
def test_the_whole_priority_range_round_trips(backend: Backend, priority: int) -> None:
    job = backend.enqueue(Job(task="t", priority=priority))
    stored = backend.get(job.id)
    assert stored is not None and stored.priority == priority
    assert _claim(backend).priority == priority


def test_a_higher_priority_job_beats_an_older_lower_priority_one(backend: Backend) -> None:
    t0 = _now()
    backend.enqueue(Job(task="old", run_at=t0 - timedelta(hours=1), created_at=t0))
    urgent = backend.enqueue(Job(task="urgent", priority=1, run_at=t0, created_at=t0))
    assert _claim(backend, now=t0).id == urgent.id


def test_claims_come_out_in_descending_priority_order(backend: Backend) -> None:
    t0 = _now()
    # Enqueued out of order, with run_at pointing the other way, so neither
    # insertion order nor age can produce the expected order by accident.
    priorities = [0, 5, -3, 10, 5, 0]
    for i, priority in enumerate(priorities):
        backend.enqueue(Job(task=str(i), priority=priority, run_at=t0 - timedelta(seconds=i)))
    claimed = [_claim(backend, now=t0).priority for _ in priorities]
    assert claimed == sorted(priorities, reverse=True)
    assert backend.claim(now=t0) is None


def test_negative_priorities_run_after_the_default(backend: Backend) -> None:
    t0 = _now()
    backend.enqueue(Job(task="low", priority=-1, run_at=t0 - timedelta(hours=1)))
    normal = backend.enqueue(Job(task="normal", run_at=t0))
    assert _claim(backend, now=t0).id == normal.id


def test_equal_priorities_keep_the_run_at_then_created_at_order(backend: Backend) -> None:
    t0 = _now()
    sec = timedelta(seconds=1)
    # Enqueued in the reverse of the expected order.
    third = backend.enqueue(Job(task="3", priority=2, run_at=t0, created_at=t0))
    second = backend.enqueue(Job(task="2", priority=2, run_at=t0, created_at=t0 - sec))
    first = backend.enqueue(Job(task="1", priority=2, run_at=t0 - sec, created_at=t0))
    order = [_claim(backend, now=t0).id for _ in range(3)]
    assert order == [first.id, second.id, third.id]


def test_a_high_priority_job_that_is_not_due_does_not_block_a_due_one(backend: Backend) -> None:
    t0 = _now()
    backend.enqueue(Job(task="soon", priority=100, run_at=t0 + timedelta(minutes=1)))
    due = backend.enqueue(Job(task="now", priority=0, run_at=t0))
    assert _claim(backend, now=t0).id == due.id
    assert backend.claim(now=t0) is None
    # Once it is due it goes first again.
    assert _claim(backend, now=t0 + timedelta(minutes=1)).priority == 100


def test_priority_does_not_cross_queues(backend: Backend) -> None:
    backend.enqueue(Job(task="vip", queue="other", priority=100))
    mine = backend.enqueue(Job(task="mine", queue="default", priority=-100))
    assert _claim(backend, "default").id == mine.id


def test_a_retried_job_keeps_its_priority(backend: Backend) -> None:
    t0 = _now()
    job = backend.enqueue(Job(task="t", priority=4, run_at=t0))
    backend.enqueue(Job(task="rival", priority=3, run_at=t0 - timedelta(hours=1)))
    first = _claim(backend, now=t0)
    assert first.id == job.id
    backend.fail(first, "boom")
    # Failed once, due again at once, and still ahead of the older, lower-priority rival.
    again = _claim(backend, now=t0)
    assert (again.id, again.priority, again.attempts) == (job.id, 4, 2)


def test_a_reaped_job_keeps_its_priority(backend: Backend) -> None:
    t0 = _now()
    job = backend.enqueue(Job(task="t", priority=4, run_at=t0))
    _claim(backend, now=t0, visibility_timeout=timedelta(seconds=1))
    assert backend.reap(now=t0 + timedelta(seconds=1)) == 1
    stored = backend.get(job.id)
    assert stored is not None and stored.status is JobStatus.QUEUED and stored.priority == 4


def test_a_redriven_job_keeps_its_priority(backend: Backend) -> None:
    dead = _kill(backend, priority=9)
    assert backend.redrive(dead.id).priority == 9
    assert _claim(backend).priority == 9


def test_an_existing_idempotency_key_keeps_the_stored_priority(backend: Backend) -> None:
    first = backend.enqueue(Job(task="t", idempotency_key="k", priority=1))
    again = backend.enqueue(Job(task="t", idempotency_key="k", priority=50))
    assert again.id == first.id and again.priority == 1


def test_concurrent_claims_take_each_job_once_and_each_thread_never_goes_back_up_in_priority(
    backend: Backend,
) -> None:
    # Jobs only leave the queue here, so the best job a thread can take never
    # gets better: a later claim in one thread must not return a higher
    # priority than an earlier one. That holds on Postgres too, where SKIP
    # LOCKED may hand a claim the second-best job while another claim holds
    # the best one (D009): the best one is then RUNNING, not queued.
    t0 = _now()
    n_jobs, n_threads = 60, 6
    for i in range(n_jobs):
        backend.enqueue(Job(task=str(i), priority=i % 5, run_at=t0))
    barrier = threading.Barrier(n_threads)
    taken: list[list[Job]] = [[] for _ in range(n_threads)]

    def work(slot: int) -> None:
        barrier.wait()
        while (job := backend.claim(now=t0)) is not None:
            taken[slot].append(job)

    threads = [threading.Thread(target=work, args=(i,)) for i in range(n_threads)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    jobs = [j for per_thread in taken for j in per_thread]
    assert len({j.id for j in jobs}) == len(jobs) == n_jobs
    for per_thread in taken:
        priorities = [j.priority for j in per_thread]
        assert priorities == sorted(priorities, reverse=True)


# --- per-queue rate limits (D021, D026) ---------------------------------------

RL_T0 = datetime(2030, 1, 1, 12, 0, 0, tzinfo=UTC)


def _after(seconds: float) -> datetime:
    return RL_T0 + timedelta(seconds=seconds)


def _enqueue_due(backend: Backend, n: int, queue: str = "default", **fields: Any) -> list[Job]:
    """`n` jobs that are due at RL_T0 and long after."""
    run_at = RL_T0 - timedelta(hours=1)
    return [
        backend.enqueue(Job(task=f"t{i}", queue=queue, run_at=run_at, **fields)) for i in range(n)
    ]


def _drain(backend: Backend, now: datetime, queue: str = "default") -> list[Job]:
    """Claim from `queue` at `now` until `claim` returns None."""
    claimed = []
    while (job := backend.claim(queue, now=now)) is not None:
        claimed.append(job)
    return claimed


def test_a_queue_has_no_rate_limit_until_one_is_set(backend: Backend) -> None:
    assert backend.get_rate_limit("default") is None


def test_set_rate_limit_then_get_and_clear(backend: Backend) -> None:
    limit = RateLimit(rate=0.1, burst=3)
    backend.set_rate_limit("mail", limit, now=RL_T0)
    assert backend.get_rate_limit("mail") == limit
    assert backend.get_rate_limit("default") is None
    backend.set_rate_limit("mail", None, now=RL_T0)
    assert backend.get_rate_limit("mail") is None
    # Clearing a queue that has no limit is not an error.
    backend.set_rate_limit("mail", None, now=RL_T0)


def test_set_rate_limit_rejects_a_naive_now_and_changes_nothing(backend: Backend) -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        backend.set_rate_limit("default", RateLimit(rate=1, burst=1), now=datetime(2030, 1, 1))
    assert backend.get_rate_limit("default") is None


def test_a_new_limit_starts_with_a_full_bucket_then_refuses(backend: Backend) -> None:
    jobs = _enqueue_due(backend, 10)
    backend.set_rate_limit("default", RateLimit(rate=1, burst=3), now=RL_T0)
    claimed = _drain(backend, RL_T0)
    assert [j.id for j in claimed] == [j.id for j in jobs[:3]]
    for job in jobs[3:]:
        stored = backend.get(job.id)
        assert stored is not None and (stored.status, stored.attempts) == (JobStatus.QUEUED, 0)


def test_tokens_refill_with_the_injected_now_up_to_burst(backend: Backend) -> None:
    _enqueue_due(backend, 30)
    backend.set_rate_limit("default", RateLimit(rate=2, burst=3), now=RL_T0)
    assert len(_drain(backend, RL_T0)) == 3
    assert backend.claim(now=_after(0.4)) is None  # 0.8 of a token
    assert len(_drain(backend, _after(0.5))) == 1  # the 0.8 became 1.0
    assert backend.claim(now=_after(0.5)) is None
    assert len(_drain(backend, _after(10))) == 3  # 20 tokens accrued, the bucket holds 3


def test_an_empty_bucket_does_not_consume_a_due_job(backend: Backend) -> None:
    (job,) = _enqueue_due(backend, 1)
    backend.set_rate_limit("default", RateLimit(rate=1, burst=1), now=RL_T0)
    (first,) = _enqueue_due(backend, 1, priority=5)
    assert _claim(backend, now=RL_T0).id == first.id
    for _ in range(3):
        assert backend.claim(now=RL_T0) is None
    stored = backend.get(job.id)
    assert stored is not None and (stored.status, stored.attempts) == (JobStatus.QUEUED, 0)
    assert _claim(backend, now=_after(1)).id == job.id


def test_a_claim_that_finds_no_job_does_not_spend_a_token(backend: Backend) -> None:
    backend.set_rate_limit("default", RateLimit(rate=1, burst=2), now=RL_T0)
    for _ in range(5):
        assert backend.claim(now=RL_T0) is None  # empty queue
    backend.enqueue(Job(task="later", run_at=_after(60)))
    assert backend.claim(now=RL_T0) is None  # a job, but not due
    _enqueue_due(backend, 5)
    assert len(_drain(backend, RL_T0)) == 2


def test_a_queue_without_a_limit_is_not_capped_by_another_queues_limit(backend: Backend) -> None:
    _enqueue_due(backend, 5, queue="limited")
    _enqueue_due(backend, 5, queue="free")
    backend.set_rate_limit("limited", RateLimit(rate=1, burst=1), now=RL_T0)
    assert len(_drain(backend, RL_T0, "limited")) == 1
    assert len(_drain(backend, RL_T0, "free")) == 5


def test_each_queue_has_its_own_bucket(backend: Backend) -> None:
    _enqueue_due(backend, 5, queue="a")
    _enqueue_due(backend, 5, queue="b")
    backend.set_rate_limit("a", RateLimit(rate=1, burst=1), now=RL_T0)
    backend.set_rate_limit("b", RateLimit(rate=1, burst=2), now=RL_T0)
    assert len(_drain(backend, RL_T0, "a")) == 1
    assert len(_drain(backend, RL_T0, "b")) == 2


def test_clearing_a_limit_lifts_the_cap(backend: Backend) -> None:
    _enqueue_due(backend, 5)
    backend.set_rate_limit("default", RateLimit(rate=1, burst=1), now=RL_T0)
    assert len(_drain(backend, RL_T0)) == 1
    backend.set_rate_limit("default", None, now=RL_T0)
    assert len(_drain(backend, RL_T0)) == 4


def test_clearing_then_setting_a_limit_starts_with_a_full_bucket(backend: Backend) -> None:
    _enqueue_due(backend, 10)
    limit = RateLimit(rate=1, burst=2)
    backend.set_rate_limit("default", limit, now=RL_T0)
    assert len(_drain(backend, RL_T0)) == 2
    backend.set_rate_limit("default", None, now=RL_T0)
    backend.set_rate_limit("default", limit, now=RL_T0)
    assert len(_drain(backend, RL_T0)) == 2


def test_setting_the_same_limit_again_does_not_refill_the_bucket(backend: Backend) -> None:
    # An application that sets its limits at every start must not hand out a
    # fresh burst each time it restarts.
    _enqueue_due(backend, 10)
    limit = RateLimit(rate=1, burst=3)
    backend.set_rate_limit("default", limit, now=RL_T0)
    assert len(_drain(backend, RL_T0)) == 3
    backend.set_rate_limit("default", limit, now=RL_T0)
    assert backend.claim(now=RL_T0) is None
    backend.set_rate_limit("default", limit, now=_after(2))  # two tokens accrued
    assert len(_drain(backend, _after(2))) == 2


def test_raising_a_limit_does_not_top_up_the_bucket(backend: Backend) -> None:
    _enqueue_due(backend, 20)
    backend.set_rate_limit("default", RateLimit(rate=1, burst=2), now=RL_T0)
    assert len(_drain(backend, RL_T0)) == 2
    backend.set_rate_limit("default", RateLimit(rate=1, burst=10), now=RL_T0)
    assert backend.claim(now=RL_T0) is None
    assert len(_drain(backend, _after(3))) == 3  # the new burst fills at the rate


def test_time_before_a_change_is_credited_at_the_old_rate(backend: Backend) -> None:
    _enqueue_due(backend, 30)
    backend.set_rate_limit("default", RateLimit(rate=1, burst=10), now=RL_T0)
    assert len(_drain(backend, RL_T0)) == 10
    # Five seconds pass at 1 token per second, then the rate goes up 100-fold:
    # the five seconds are not worth 500 tokens.
    backend.set_rate_limit("default", RateLimit(rate=100, burst=10), now=_after(5))
    assert len(_drain(backend, _after(5))) == 5


def test_lowering_a_limit_cuts_the_bucket_at_once(backend: Backend) -> None:
    _enqueue_due(backend, 20)
    backend.set_rate_limit("default", RateLimit(rate=1, burst=10), now=RL_T0)
    assert len(_drain(backend, RL_T0)) == 10
    backend.set_rate_limit("default", RateLimit(rate=1, burst=10), now=_after(8))  # 8 tokens
    backend.set_rate_limit("default", RateLimit(rate=1, burst=3), now=_after(8))
    assert len(_drain(backend, _after(8))) == 3


def test_a_retry_costs_a_token_like_any_other_claim(backend: Backend) -> None:
    (job,) = _enqueue_due(backend, 1, max_attempts=5)
    backend.set_rate_limit("default", RateLimit(rate=1, burst=2), now=RL_T0)
    first = _claim(backend, now=RL_T0)
    backend.fail(first, "boom")  # due again at once
    second = _claim(backend, now=RL_T0)
    assert (second.id, second.attempts) == (job.id, 2)
    backend.fail(second, "boom")
    assert backend.claim(now=RL_T0) is None  # the bucket is empty, the retry waits
    assert _claim(backend, now=_after(1)).attempts == 3


def test_a_reaped_job_costs_a_token_when_it_is_claimed_again(backend: Backend) -> None:
    (job,) = _enqueue_due(backend, 1, max_attempts=5)
    backend.set_rate_limit("default", RateLimit(rate=0.01, burst=1), now=RL_T0)  # one per 100 s
    timeout = timedelta(seconds=30)
    claimed = _claim(backend, now=RL_T0, visibility_timeout=timeout)
    assert backend.reap(now=_after(30)) == 1
    # Reaping does not hand the token back: the lost run may have used the resource.
    assert backend.claim(now=_after(30)) is None
    again = _claim(backend, now=_after(100))
    assert (again.id, again.attempts) == (claimed.id, 2) == (job.id, 2)


def test_a_rate_limit_does_not_change_the_priority_order(backend: Backend) -> None:
    low = _enqueue_due(backend, 1, priority=-1)[0]
    high = _enqueue_due(backend, 1, priority=9)[0]
    mid = _enqueue_due(backend, 1, priority=0)[0]
    backend.set_rate_limit("default", RateLimit(rate=1, burst=2), now=RL_T0)
    assert [j.id for j in _drain(backend, RL_T0)] == [high.id, mid.id]
    assert _claim(backend, now=_after(1)).id == low.id


def test_a_clock_that_steps_back_mints_no_tokens(backend: Backend) -> None:
    _enqueue_due(backend, 10)
    backend.set_rate_limit("default", RateLimit(rate=2, burst=1), now=RL_T0)
    assert len(_drain(backend, _after(10))) == 1  # the bucket's time is now 10 s
    assert backend.claim(now=_after(5)) is None  # a worker whose clock is behind
    # The stretch between 5 s and 10 s is not counted again: half a token at 10.25 s.
    assert backend.claim(now=_after(10.25)) is None
    assert len(_drain(backend, _after(10.5))) == 1


def test_a_limit_set_in_the_future_of_a_workers_clock_is_not_topped_up_early(
    backend: Backend,
) -> None:
    _enqueue_due(backend, 10)
    backend.set_rate_limit("default", RateLimit(rate=1, burst=2), now=_after(100))
    assert len(_drain(backend, _after(100))) == 2
    assert backend.claim(now=RL_T0) is None  # earlier than the bucket's time: nothing accrues


def test_concurrent_claims_never_exceed_the_bucket(backend: Backend) -> None:
    # 8 threads race for 200 due jobs at one instant. The bucket holds 25 tokens
    # and nothing refills at a fixed `now`, so exactly 25 jobs may go out, each
    # to one thread. On Postgres every claim is its own session.
    n_jobs, burst, n_threads = 200, 25, 8
    _enqueue_due(backend, n_jobs)
    backend.set_rate_limit("default", RateLimit(rate=1, burst=burst), now=RL_T0)
    claimed: list[uuid.UUID] = []
    failures: list[BaseException] = []
    lock = threading.Lock()
    start = threading.Barrier(n_threads, timeout=30)

    def worker() -> None:
        try:
            start.wait()
            while (job := backend.claim(now=RL_T0)) is not None:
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
    if failures:
        raise failures[0]
    assert len(claimed) == len(set(claimed)) == burst
    # Spent exactly: the next token arrives after 1 / rate seconds, not before.
    assert backend.claim(now=_after(0.9)) is None
    assert _claim(backend, now=_after(1)) is not None


def test_changing_and_clearing_a_limit_while_workers_claim_loses_nothing(backend: Backend) -> None:
    # Setters and claimers on one queue at once: no call fails or deadlocks, and
    # no job is claimed twice. (How many go out depends on the interleaving, as
    # clearing a limit lifts it.)
    n_jobs = 150
    _enqueue_due(backend, n_jobs)
    claimed: list[uuid.UUID] = []
    failures: list[BaseException] = []
    lock = threading.Lock()
    start = threading.Barrier(6, timeout=30)

    def claimer() -> None:
        try:
            start.wait()
            while True:
                job = backend.claim(now=RL_T0)
                if job is not None:
                    with lock:
                        claimed.append(job.id)
                    continue
                with lock:
                    if len(claimed) >= n_jobs:
                        return
                backend.set_rate_limit("default", None, now=RL_T0)  # lets the rest drain
        except BaseException as exc:
            with lock:
                failures.append(exc)

    def setter(burst: int) -> None:
        try:
            start.wait()
            for i in range(40):
                limit = RateLimit(rate=1, burst=burst) if i % 3 else None
                backend.set_rate_limit("default", limit, now=RL_T0)
        except BaseException as exc:
            with lock:
                failures.append(exc)

    threads = [threading.Thread(target=claimer) for _ in range(4)]
    threads += [threading.Thread(target=setter, args=(b,)) for b in (2, 7)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=60)
    if failures:
        raise failures[0]
    assert not any(t.is_alive() for t in threads)
    assert len(claimed) == len(set(claimed))


# --- claim_or_next_token (D028) -----------------------------------------------


def test_claim_or_next_token_reports_nothing_extra_without_a_limit(backend: Backend) -> None:
    assert backend.claim_or_next_token(now=RL_T0) == ClaimResult()
    [job] = _enqueue_due(backend, 1)

    result = backend.claim_or_next_token(now=RL_T0, visibility_timeout=timedelta(seconds=7))

    assert result.job is not None and result.job.id == job.id
    assert result.job.status is JobStatus.RUNNING
    assert result.job.locked_until == _after(7)
    assert result.next_token_at is None


def test_claim_or_next_token_says_when_the_refused_claim_can_succeed(backend: Backend) -> None:
    backend.set_rate_limit("default", RateLimit(rate=10, burst=1), now=RL_T0)
    jobs = _enqueue_due(backend, 2)
    first = backend.claim_or_next_token(now=RL_T0)
    assert first.job is not None and first.next_token_at is None

    refused = backend.claim_or_next_token(now=_after(0.04))

    assert refused == ClaimResult(next_token_at=_after(0.1))
    assert backend.claim_or_next_token(now=_after(0.1) - timedelta(microseconds=1)) == refused
    second = backend.claim_or_next_token(now=_after(0.1))
    assert second.job is not None
    assert {first.job.id, second.job.id} == {job.id for job in jobs}


def test_claim_or_next_token_reports_an_empty_bucket_even_with_nothing_due(
    backend: Backend,
) -> None:
    backend.set_rate_limit("default", RateLimit(rate=1, burst=1), now=RL_T0)
    _enqueue_due(backend, 1)
    assert backend.claim_or_next_token(now=RL_T0).job is not None

    assert backend.claim_or_next_token(now=RL_T0) == ClaimResult(next_token_at=_after(1))
    # With a token back in the bucket, an empty queue is only empty.
    assert backend.claim_or_next_token(now=_after(1)) == ClaimResult()


def test_the_next_token_counts_from_the_buckets_time_when_the_callers_clock_is_behind(
    backend: Backend,
) -> None:
    backend.set_rate_limit("default", RateLimit(rate=1, burst=1), now=_after(100))
    _enqueue_due(backend, 2)
    assert backend.claim_or_next_token(now=_after(100)).job is not None

    assert backend.claim_or_next_token(now=RL_T0) == ClaimResult(next_token_at=_after(101))


def test_claim_or_next_token_rejects_what_claim_rejects(backend: Backend) -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        backend.claim_or_next_token(now=datetime(2030, 1, 1))
    with pytest.raises(ValueError, match="visibility_timeout"):
        backend.claim_or_next_token(visibility_timeout=timedelta(0))


# --- oldest_due_age ------------------------------------------------------------


def _minutes(n: float) -> timedelta:
    return timedelta(minutes=n)


def test_oldest_due_age_is_none_for_an_empty_queue(backend: Backend) -> None:
    assert backend.oldest_due_age("default", now=T0) is None


def test_oldest_due_age_counts_a_job_from_the_instant_it_is_due(backend: Backend) -> None:
    backend.enqueue(Job(task="t", run_at=T0))
    assert backend.oldest_due_age("default", now=T0 - timedelta(microseconds=1)) is None
    assert backend.oldest_due_age("default", now=T0) == timedelta(0)
    assert backend.oldest_due_age("default", now=T0 + _minutes(90)) == _minutes(90)


def test_oldest_due_age_counts_only_queued_jobs(backend: Backend) -> None:
    backend.enqueue(Job(task="t", run_at=T0, max_attempts=1))
    backend.enqueue(Job(task="t", run_at=T0))
    backend.enqueue(Job(task="t", run_at=T0))
    dies = _claim(backend, now=T0)
    succeeds = _claim(backend, now=T0)
    _claim(backend, now=T0)  # stays RUNNING
    backend.fail(dies, "boom")
    backend.ack(succeeds)
    assert backend.stats() == {"default": _counts(running=1, succeeded=1, dead=1)}
    assert backend.oldest_due_age("default", now=T0 + _minutes(60)) is None


def test_oldest_due_age_follows_run_at_not_created_at(backend: Backend) -> None:
    # Created long ago but scheduled recently, and the other way round.
    backend.enqueue(Job(task="old", created_at=T0 - _minutes(500), run_at=T0 - _minutes(1)))
    backend.enqueue(Job(task="new", created_at=T0 - _minutes(2), run_at=T0 - _minutes(30)))
    assert backend.oldest_due_age("default", now=T0) == _minutes(30)


@pytest.mark.parametrize("oldest_priority", [MIN_PRIORITY, -1, 0, 7, MAX_PRIORITY])
def test_oldest_due_age_looks_at_every_priority(backend: Backend, oldest_priority: int) -> None:
    for priority in (MIN_PRIORITY, -1, 0, 7, MAX_PRIORITY):
        ago = _minutes(60) if priority == oldest_priority else _minutes(1)
        backend.enqueue(Job(task="t", priority=priority, run_at=T0 - ago))
    assert backend.oldest_due_age("default", now=T0) == _minutes(60)


def test_oldest_due_age_is_not_hidden_by_jobs_that_are_not_due(backend: Backend) -> None:
    for priority in (10, 5):
        backend.enqueue(Job(task="later", priority=priority, run_at=T0 + _minutes(60)))
    backend.enqueue(Job(task="due", priority=0, run_at=T0 - _minutes(3)))
    assert backend.oldest_due_age("default", now=T0) == _minutes(3)


def test_oldest_due_age_matches_a_scan_of_the_jobs(backend: Backend) -> None:
    # Seeded mixes of priorities, run times and queues, against the definition.
    rng = random.Random(81)
    for case in range(20):
        queue = f"q{case}"
        jobs = [
            backend.enqueue(
                Job(
                    task="t",
                    queue=queue,
                    priority=rng.randint(-3, 3),
                    run_at=T0 + _minutes(rng.randint(-30, 30)),
                )
            )
            for _ in range(rng.randint(1, 12))
        ]
        for offset in (-31, -10, 0, 10, 31):
            now = T0 + _minutes(offset)
            due = [now - j.run_at for j in jobs if j.run_at <= now]
            assert backend.oldest_due_age(queue, now=now) == max(due, default=None)


def test_oldest_due_age_of_a_retried_job_counts_from_retry_at(backend: Backend) -> None:
    backend.enqueue(Job(task="t", run_at=T0))
    backend.fail(_claim(backend, now=T0), "boom", retry_at=T0 + _minutes(10))
    assert backend.oldest_due_age("default", now=T0 + _minutes(9)) is None
    assert backend.oldest_due_age("default", now=T0 + _minutes(12)) == _minutes(2)


@pytest.mark.parametrize("requeue", ["fail", "reap"])
def test_oldest_due_age_of_a_job_requeued_without_a_delay_counts_from_run_at(
    backend: Backend, requeue: str
) -> None:
    backend.enqueue(Job(task="t", run_at=T0))
    job = _claim(backend, now=T0, visibility_timeout=_minutes(5))
    if requeue == "fail":
        backend.fail(job, "boom")
    else:
        assert backend.reap(now=T0 + _minutes(5)) == 1
    assert backend.oldest_due_age("default", now=T0 + _minutes(6)) == _minutes(6)


def test_oldest_due_age_of_a_redriven_job_counts_from_the_redrive(backend: Backend) -> None:
    job = _kill(backend)  # its run_at is the real present, long before T0
    backend.redrive(job.id, now=T0)
    assert backend.oldest_due_age("default", now=T0 + _minutes(1)) == _minutes(1)


def test_oldest_due_age_looks_at_one_queue(backend: Backend) -> None:
    for queue, ago in (("mail", 5), ("images", 50), ("", 500)):
        backend.enqueue(Job(task="t", queue=queue, run_at=T0 - _minutes(ago)))
    assert backend.oldest_due_age("mail", now=T0) == _minutes(5)
    assert backend.oldest_due_age("images", now=T0) == _minutes(50)
    assert backend.oldest_due_age("", now=T0) == _minutes(500)
    assert backend.oldest_due_age("no-such-queue", now=T0) is None


def test_oldest_due_age_ignores_the_rate_limit_and_takes_no_token(backend: Backend) -> None:
    backend.set_rate_limit("default", RateLimit(rate=0.001, burst=1), now=T0)
    backend.enqueue(Job(task="t", run_at=T0))
    backend.enqueue(Job(task="t", run_at=T0))
    assert backend.oldest_due_age("default", now=T0) == timedelta(0)
    _claim(backend, now=T0)  # the one token is still there
    assert backend.claim(now=T0 + _minutes(1)) is None
    assert backend.oldest_due_age("default", now=T0 + _minutes(1)) == _minutes(1)


def test_oldest_due_age_defaults_to_the_current_time(backend: Backend) -> None:
    run_at = datetime.now(UTC) - _minutes(60)
    backend.enqueue(Job(task="t", run_at=run_at))
    before = datetime.now(UTC)
    age = backend.oldest_due_age("default")
    assert age is not None
    assert before - run_at <= age <= datetime.now(UTC) - run_at


def test_oldest_due_age_rejects_naive_now(backend: Backend) -> None:
    with pytest.raises(ValueError):
        backend.oldest_due_age("default", now=datetime(2030, 1, 1))


def test_oldest_due_age_is_elapsed_time_across_a_clock_change(backend: Backend) -> None:
    # Berlin's clocks go back an hour at 01:00 UTC on 2030-10-27, so 02:30 happens
    # twice there. Both datetimes read 02:30 and share a tzinfo, yet are an hour apart.
    berlin = ZoneInfo("Europe/Berlin")
    run_at = datetime(2030, 10, 27, 0, 30, tzinfo=UTC).astimezone(berlin)
    now = datetime(2030, 10, 27, 1, 30, tzinfo=UTC).astimezone(berlin)
    backend.enqueue(Job(task="t", run_at=run_at))
    assert backend.oldest_due_age("default", now=now) == timedelta(hours=1)


def test_oldest_due_age_compares_instants_across_a_clock_change(backend: Backend) -> None:
    # 00:45 UTC reads 02:45 in Berlin and 01:30 UTC, later, reads 02:30: by wall
    # clock their order is the wrong way round.
    berlin = ZoneInfo("Europe/Berlin")
    first = datetime(2030, 10, 27, 0, 45, tzinfo=UTC).astimezone(berlin)
    second = datetime(2030, 10, 27, 1, 30, tzinfo=UTC).astimezone(berlin)
    backend.enqueue(Job(task="t", run_at=second))
    assert backend.oldest_due_age("default", now=first) is None  # not due yet

    backend.enqueue(Job(task="t", run_at=first))
    now = datetime(2030, 10, 27, 2, 0, tzinfo=UTC).astimezone(berlin)
    assert backend.oldest_due_age("default", now=now) == _minutes(75)


def test_oldest_due_age_with_a_job_scheduled_at_the_end_of_time(backend: Backend) -> None:
    # A "never" run_at whose UTC equivalent is past datetime.max.
    never = datetime.max.replace(tzinfo=timezone(timedelta(hours=-5)))
    backend.enqueue(Job(task="t", run_at=never))
    assert backend.oldest_due_age("default", now=T0) is None
    backend.enqueue(Job(task="t", run_at=T0))
    assert backend.oldest_due_age("default", now=T0) == timedelta(0)


# --- oldest_due_ages: the helper behind `stats` and `GET /metrics` (D046) ---------


def test_oldest_due_ages_is_the_age_per_queue_with_zero_where_none_is_due(
    backend: Backend,
) -> None:
    backend.enqueue(Job(task="t", queue="late", run_at=T0 - _minutes(30)))
    backend.enqueue(Job(task="t", queue="late", run_at=T0 - _minutes(5)))
    backend.enqueue(Job(task="t", queue="later", run_at=T0 + _minutes(5)))  # not due yet
    backend.enqueue(Job(task="t", queue="running", run_at=T0 - _minutes(9)))
    _claim(backend, "running", now=T0)  # nothing is waiting there now
    ages = oldest_due_ages(backend, ["late", "later", "running", "never-used"], now=T0)
    assert ages == {
        "late": _minutes(30),
        "later": timedelta(0),
        "running": timedelta(0),
        "never-used": timedelta(0),
    }
    assert list(ages) == ["late", "later", "running", "never-used"]  # the order it was given


def test_oldest_due_ages_takes_the_names_of_a_stats_result(backend: Backend) -> None:
    backend.enqueue(Job(task="t", queue="b", run_at=T0 - _minutes(2)))
    backend.enqueue(Job(task="t", queue="a", run_at=T0 - _minutes(1)))
    assert oldest_due_ages(backend, backend.stats(), now=T0) == {"a": _minutes(1), "b": _minutes(2)}


def test_oldest_due_ages_of_no_queues_is_empty_and_asks_nothing(backend: Backend) -> None:
    assert oldest_due_ages(backend, [], now=T0) == {}
    assert oldest_due_ages(backend, {}) == {}


def test_oldest_due_ages_reads_every_queue_at_one_instant(backend: Backend) -> None:
    seen: list[datetime] = []
    real = backend.oldest_due_age

    def spy(queue: str, now: datetime | None = None) -> timedelta | None:
        assert now is not None
        seen.append(now)
        return real(queue, now)

    backend.oldest_due_age = spy  # type: ignore[method-assign]
    backend.enqueue(Job(task="t", queue="a", run_at=T0 - _minutes(1)))
    backend.enqueue(Job(task="t", queue="b", run_at=T0 - _minutes(1)))
    oldest_due_ages(backend, ["a", "b", "c"])  # no `now`: one is taken and shared
    assert len(seen) == 3 and len(set(seen)) == 1 and seen[0].tzinfo is not None


def test_oldest_due_ages_rejects_a_naive_now_before_reading(backend: Backend) -> None:
    with pytest.raises(ValueError, match="now"):
        oldest_due_ages(backend, [], now=datetime(2030, 1, 1))  # even with no queue to ask


def test_the_limits_are_inclusive() -> None:
    job = Job(task="t", queue="q" * MAX_QUEUE_LENGTH, max_attempts=MAX_ATTEMPTS_LIMIT)
    assert (len(job.queue), job.max_attempts) == (MAX_QUEUE_LENGTH, MAX_ATTEMPTS_LIMIT)
    assert Job(task="t", max_attempts=1).max_attempts == 1


def test_the_largest_queue_name_and_max_attempts_round_trip(backend: Backend) -> None:
    """The limits are inclusive, and the longest name in bytes (4-byte characters) is stored."""
    queue = "\N{ROCKET}" * MAX_QUEUE_LENGTH
    stored = backend.enqueue(Job(task="t", queue=queue, max_attempts=MAX_ATTEMPTS_LIMIT))
    assert (stored.queue, stored.max_attempts) == (queue, MAX_ATTEMPTS_LIMIT)
    fetched = backend.get(stored.id)
    assert fetched is not None
    assert (fetched.queue, fetched.max_attempts) == (queue, MAX_ATTEMPTS_LIMIT)
    claimed = backend.claim(queue)
    assert claimed is not None and claimed.id == stored.id
    backend.fail(claimed, "boom")  # attempts (1) < max_attempts: requeued, the update fits
    again = backend.get(stored.id)
    assert again is not None and again.status is JobStatus.QUEUED


# --- queue names Postgres cannot store, in the methods that take no Job (D044) ---

_LIMIT = RateLimit(rate=5, burst=5)

# Every Backend method that takes a queue name without a Job, by name.
_QUEUE_CALLS: dict[str, Callable[[Backend, str], object]] = {
    "claim": lambda backend, queue: backend.claim(queue),
    "claim_or_next_token": lambda backend, queue: backend.claim_or_next_token(queue),
    "list_dead": lambda backend, queue: backend.list_dead(queue),
    "redrive_dead": lambda backend, queue: backend.redrive_dead(queue),
    "set_rate_limit": lambda backend, queue: backend.set_rate_limit(queue, _LIMIT),
    "clear_rate_limit": lambda backend, queue: backend.set_rate_limit(queue, None),
    "get_rate_limit": lambda backend, queue: backend.get_rate_limit(queue),
    "stats": lambda backend, queue: backend.stats(queue),
    "oldest_due_age": lambda backend, queue: backend.oldest_due_age(queue),
}

_UNSTORABLE_QUEUES = [
    ("a\x00b", "queue must not contain NUL characters"),
    ("\x00", "queue must not contain NUL characters"),
    ("a\ud800b", "queue must be valid Unicode text"),
    ("\udcff", "queue must be valid Unicode text"),
]


@pytest.mark.parametrize("call", _QUEUE_CALLS)
@pytest.mark.parametrize(
    ("queue", "message"), _UNSTORABLE_QUEUES, ids=[q for q, _ in _UNSTORABLE_QUEUES]
)
def test_a_queue_name_postgres_cannot_store_is_refused_by_every_method_that_takes_one(
    backend: Backend, call: str, queue: str, message: str
) -> None:
    """The same ValueError `Job` raises for its queue, on every backend (D038, D044)."""
    with pytest.raises(ValueError) as exc_info:
        _QUEUE_CALLS[call](backend, queue)
    assert str(exc_info.value) == message


def test_the_table_covers_every_method_that_takes_a_queue_name() -> None:
    """A new `Backend` method with a `queue` argument must be added to `_QUEUE_CALLS`."""
    with_a_queue = {
        name
        for name, member in vars(Backend).items()
        if callable(member)
        and not name.startswith("_")
        and "queue"
        in inspect.signature(member).parameters  # the convention: the argument is `queue`
    }
    assert with_a_queue == set(_QUEUE_CALLS) - {"clear_rate_limit"}


def test_a_refused_queue_name_changes_nothing(backend: Backend) -> None:
    dead = backend.enqueue(Job(task="t", queue="q", status=JobStatus.DEAD, attempts=3))
    with pytest.raises(ValueError):
        backend.redrive_dead("a\x00b")
    stored = backend.get(dead.id)
    assert stored is not None and stored.status is JobStatus.DEAD
    job = backend.enqueue(Job(task="t", queue="q"))
    with pytest.raises(ValueError):
        backend.claim("a\x00b")
    with pytest.raises(ValueError):
        backend.set_rate_limit("a\x00b", _LIMIT)
    assert backend.get_rate_limit("q") is None
    counts = {**dict.fromkeys(JobStatus, 0), JobStatus.QUEUED: 1, JobStatus.DEAD: 1}
    assert backend.stats() == {"q": counts}
    claimed = backend.claim("q")
    assert claimed is not None and claimed.id == job.id


@pytest.mark.parametrize("call", ["list_dead", "redrive_dead", "stats"])
def test_no_queue_filter_still_means_every_queue(backend: Backend, call: str) -> None:
    """`None` is not a queue name: the filters keep reading it as "every queue"."""
    backend.enqueue(Job(task="t"))
    getattr(backend, call)(None)
    getattr(backend, call)()


@pytest.mark.parametrize(
    "queue",
    [
        "tab\there",
        "caf\u00e9",
        "rocket \U0001f680",
        "",
        "\ud7ff",
        "\ue000",
        "q" * (MAX_QUEUE_LENGTH + 1),
    ],
    ids=["tab", "accent", "astral", "empty", "before-surrogates", "after-surrogates", "too-long"],
)
@pytest.mark.parametrize("call", _QUEUE_CALLS)
def test_any_other_queue_name_is_not_refused(backend: Backend, call: str, queue: str) -> None:
    """Only the character rule applies, not the length limit, so an older, longer name works."""
    _QUEUE_CALLS[call](backend, queue)


def test_a_queue_name_postgres_cannot_store_is_refused_before_connecting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """On Postgres the refusal is Python's: no connection is opened for it."""

    def no_connection() -> psycopg.Connection[Any]:
        raise AssertionError("connected for a queue name that is refused")

    backend = PostgresBackend("host=127.0.0.1 port=1 connect_timeout=1")
    monkeypatch.setattr(backend, "_connect", no_connection)
    for call in _QUEUE_CALLS.values():
        with pytest.raises(ValueError):
            call(backend, "a\x00b")


def test_the_queue_name_is_checked_before_the_other_arguments(backend: Backend) -> None:
    """A bad name wins over a bad `limit` or a naive `now`, as D044 says."""
    naive = datetime(2030, 1, 1)
    calls: list[Callable[[], object]] = [
        lambda: backend.list_dead("a\x00b", limit=0),
        lambda: backend.redrive_dead("a\x00b", limit=0),
        lambda: backend.redrive_dead("a\x00b", now=naive),
        lambda: backend.claim("a\x00b", now=naive),
        lambda: backend.claim("a\x00b", visibility_timeout=timedelta(0)),
        lambda: backend.set_rate_limit("a\x00b", _LIMIT, now=naive),
        lambda: backend.oldest_due_age("a\x00b", now=naive),
    ]
    for call in calls:
        with pytest.raises(ValueError, match="queue must not contain NUL"):
            call()


def test_require_storable_queue_names_the_queue_and_passes_none() -> None:
    require_storable_queue(None)
    require_storable_queue("ok")
    with pytest.raises(ValueError, match="queue must not contain NUL"):
        require_storable_queue("\x00")


def test_ping_returns_none_and_changes_nothing(backend: Backend) -> None:
    """A readiness probe reads no job and writes none (D050), however often it runs."""
    job = backend.enqueue(Job(task="t", queue="mail"))
    before = (backend.stats(), backend.get(job.id))
    assert [backend.ping() for _ in range(3)] == [None, None, None]
    assert (backend.stats(), backend.get(job.id)) == before


def test_ping_works_on_an_empty_backend_and_leaves_the_job_claimable(backend: Backend) -> None:
    backend.ping()
    job = backend.enqueue(Job(task="t"))
    backend.ping()
    claimed = backend.claim()
    assert claimed is not None and (claimed.id, claimed.attempts) == (job.id, 1)
    backend.ping()  # also while a job is running
    assert backend.get(job.id) == claimed


def test_ping_from_many_threads_at_once_is_safe_next_to_claims(backend: Backend) -> None:
    jobs = [backend.enqueue(Job(task="t")) for _ in range(40)]
    claimed: list[uuid.UUID] = []
    errors: list[BaseException] = []
    start = threading.Barrier(8)

    def pinger() -> None:
        try:
            start.wait(10)
            for _ in range(25):
                backend.ping()
        except BaseException as exc:
            errors.append(exc)

    def claimer() -> None:
        try:
            start.wait(10)
            while (job := backend.claim()) is not None:
                claimed.append(job.id)
        except BaseException as exc:
            errors.append(exc)

    threads = [threading.Thread(target=pinger) for _ in range(6)]
    threads += [threading.Thread(target=claimer) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(30)
    assert errors == []
    assert sorted(claimed) == sorted(job.id for job in jobs)  # each job exactly once
