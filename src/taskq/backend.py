"""Storage backends.

`Backend` is the contract every storage engine implements. `InMemoryBackend`
is the reference implementation used in tests; the Postgres backend (using
`SELECT ... FOR UPDATE SKIP LOCKED`) implements the same contract and must
pass the same test suite.
"""

from __future__ import annotations

import dataclasses
import threading
import uuid
from datetime import datetime, timedelta
from typing import Protocol

from taskq.job import Job, JobStatus, _require_aware, _require_aware_now

# How long a claim lasts unless the caller asks for another timeout. A job
# whose handler runs longer than this is reaped and run again by another
# worker (at-least-once, D002), so it should comfortably exceed normal run
# times; it is also how long a crashed worker's job waits before it is retried.
DEFAULT_VISIBILITY_TIMEOUT = timedelta(minutes=5)

# `last_error` of a job whose claim expired, the same in every backend.
CLAIM_EXPIRED_ERROR = "claim expired: the job was not acked or failed before its visibility timeout"


class ClaimLostError(ValueError):
    """`ack`/`fail` was called with a claim that is no longer current.

    The job exists but is not RUNNING under the caller's claim: it was never
    claimed, it was already finished, or the claim expired and the job was
    reaped (and maybe claimed again by another worker) (DECISIONS.md D013).
    Nothing was changed. A subclass of ValueError, which `ack`/`fail` raised
    for "not RUNNING" before claims had an identity.
    """


class Backend(Protocol):
    def enqueue(self, job: Job) -> Job:
        """Store `job` and return the job that now represents it.

        Without an `idempotency_key`, or with a key no job in `job.queue` has,
        `job` is stored and returned as is. If a job with the same key already
        exists in that queue, nothing is stored and that existing job is
        returned unchanged, whatever its status and whatever the new job's
        other fields say; `result.id != job.id` tells the caller this
        happened. Enqueuing the same keyed `Job` again (a retry) returns the
        stored copy. Keys are scoped to a queue and remembered for as long as
        the job exists. Concurrent enqueues with one key store exactly one job
        (DECISIONS.md D014).
        """
        ...

    def claim(
        self,
        queue: str = "default",
        now: datetime | None = None,
        *,
        visibility_timeout: timedelta = DEFAULT_VISIBILITY_TIMEOUT,
    ) -> Job | None:
        """Atomically take the oldest due QUEUED job and mark it RUNNING.

        Due means `run_at <= now`; ties on `run_at` go to the job created
        first. Increments `attempts`. `now` defaults to the current time and
        must be timezone-aware (ValueError otherwise). Returns None if no due
        job is available; a backend may skip due jobs it cannot take without
        waiting (Postgres skips row-locked ones, D009), so None does not
        always mean the queue is empty.

        The returned job carries a new `claim_id`, which `ack`/`fail` check,
        and `locked_until = now + visibility_timeout`, after which `reap` may
        return the job to the queue (D013). `visibility_timeout` must be
        positive (ValueError otherwise).
        """
        ...

    def ack(self, job: Job) -> None:
        """Mark a claimed job SUCCEEDED.

        `job` is the job `claim` returned; its `id` and `claim_id` are used.
        Raises KeyError if there is no such job, and ClaimLostError (a
        ValueError) if the job is not RUNNING under that claim, e.g. because
        the claim expired and the job was reaped. The check and the update are
        atomic: of several concurrent ack/fail/reap calls on one claim, exactly
        one takes effect (DECISIONS.md D010, D013).
        """
        ...

    def fail(self, job: Job, error: str, *, retry_at: datetime | None = None) -> Job:
        """Record a failure of a claimed job and return the updated job.

        Sets `last_error` to `error`, then requeues the job (QUEUED) if
        attempts remain, otherwise marks it DEAD. `attempts` already counts
        the failed run (claim incremented it). Takes the claimed job and
        raises like `ack`, with the same atomicity.

        `retry_at` is when a requeued job becomes due again: it replaces
        `run_at`, so `claim` skips the job until `now >= retry_at`
        (`taskq.retry.Backoff` computes the delay, DECISIONS.md D012). None
        keeps `run_at`, so the job is due again at once. A job that goes DEAD
        keeps its `run_at` either way. `retry_at` must be timezone-aware
        (ValueError otherwise, checked before anything changes).
        """
        ...

    def reap(self, now: datetime | None = None) -> int:
        """Return RUNNING jobs whose claim expired (`locked_until <= now`) to the queue.

        Each such job counts as a failed attempt: it is requeued (due at once)
        if attempts remain, otherwise marked DEAD, with `last_error` set to
        CLAIM_EXPIRED_ERROR, and its claim is cleared so the old worker's
        ack/fail raise ClaimLostError. Returns how many jobs were reaped.
        `now` defaults to the current time on the workers' clock and must be
        timezone-aware (DECISIONS.md D013).
        """
        ...

    def get(self, job_id: uuid.UUID) -> Job | None: ...


def _claim_expiry(now: datetime, visibility_timeout: timedelta) -> datetime:
    """`now + visibility_timeout`; rejects a timeout that is not positive."""
    if visibility_timeout <= timedelta(0):
        raise ValueError("visibility_timeout must be positive")
    return now + visibility_timeout


def _release_claim(job: Job, status: JobStatus) -> None:
    job.status = status
    job.claim_id = None
    job.locked_until = None


def _end_failed_attempt(job: Job, error: str) -> None:
    """Record a failed run (fail or reap): QUEUED if attempts remain, else DEAD."""
    job.last_error = error
    dead = job.attempts >= job.max_attempts
    _release_claim(job, JobStatus.DEAD if dead else JobStatus.QUEUED)


class InMemoryBackend:
    """Thread-safe in-memory backend. Not durable; for tests and local dev.

    It stores its own copies of jobs and hands out copies, as PostgresBackend
    does, so a caller's Job object never changes under it: in particular, a
    later claim cannot give an old object the current claim_id (D013). The
    copies are shallow; `payload` is still shared (#26).
    """

    def __init__(self) -> None:
        self._jobs: dict[uuid.UUID, Job] = {}
        self._lock = threading.Lock()

    def enqueue(self, job: Job) -> Job:
        with self._lock:
            if job.idempotency_key is not None:
                # A linear scan, which keeps the reference backend obviously
                # correct; it holds test-sized job counts, so O(n) is fine.
                for stored in self._jobs.values():
                    if (stored.queue, stored.idempotency_key) == (job.queue, job.idempotency_key):
                        return dataclasses.replace(stored)
            self._jobs[job.id] = dataclasses.replace(job)
        return job

    def claim(
        self,
        queue: str = "default",
        now: datetime | None = None,
        *,
        visibility_timeout: timedelta = DEFAULT_VISIBILITY_TIMEOUT,
    ) -> Job | None:
        now = _require_aware_now(now)
        locked_until = _claim_expiry(now, visibility_timeout)
        with self._lock:
            due = [
                j
                for j in self._jobs.values()
                if j.queue == queue and j.status is JobStatus.QUEUED and j.run_at <= now
            ]
            if not due:
                return None
            job = min(due, key=lambda j: (j.run_at, j.created_at))
            job.status = JobStatus.RUNNING
            job.attempts += 1
            job.claim_id = uuid.uuid4()
            job.locked_until = locked_until
            return dataclasses.replace(job)

    def ack(self, job: Job) -> None:
        with self._lock:
            _release_claim(self._require_claim(job), JobStatus.SUCCEEDED)

    def fail(self, job: Job, error: str, *, retry_at: datetime | None = None) -> Job:
        if retry_at is not None:
            _require_aware(retry_at, "retry_at")
        with self._lock:
            stored = self._require_claim(job)
            _end_failed_attempt(stored, error)
            if stored.status is JobStatus.QUEUED and retry_at is not None:
                stored.run_at = retry_at
            return dataclasses.replace(stored)

    def reap(self, now: datetime | None = None) -> int:
        now = _require_aware_now(now)
        with self._lock:
            expired = [
                j
                for j in self._jobs.values()
                if j.status is JobStatus.RUNNING
                and j.locked_until is not None
                and j.locked_until <= now
            ]
            for j in expired:
                _end_failed_attempt(j, CLAIM_EXPIRED_ERROR)
            return len(expired)

    def get(self, job_id: uuid.UUID) -> Job | None:
        with self._lock:
            job = self._jobs.get(job_id)
            return None if job is None else dataclasses.replace(job)

    def _require_claim(self, job: Job) -> Job:
        """The stored job, if it is RUNNING under `job`'s claim; raise otherwise."""
        stored = self._jobs.get(job.id)
        if stored is None:
            raise KeyError(f"unknown job {job.id}")
        if (
            stored.status is not JobStatus.RUNNING
            or job.claim_id is None
            or stored.claim_id != job.claim_id
        ):
            raise ClaimLostError(
                f"job {job.id} is not running under this claim (status is {stored.status})"
            )
        return stored
