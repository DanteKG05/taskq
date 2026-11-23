"""Storage backends.

`Backend` is the contract every storage engine implements. `InMemoryBackend`
is the reference implementation used in tests; the Postgres backend (using
`SELECT ... FOR UPDATE SKIP LOCKED`) implements the same contract and must
pass the same test suite.
"""

from __future__ import annotations

import threading
import uuid
from datetime import datetime
from typing import Protocol

from taskq.job import Job, JobStatus, _require_aware, _require_aware_now


class Backend(Protocol):
    def enqueue(self, job: Job) -> Job: ...

    def claim(self, queue: str = "default", now: datetime | None = None) -> Job | None:
        """Atomically take the oldest due QUEUED job and mark it RUNNING.

        Due means `run_at <= now`; ties on `run_at` go to the job created
        first. Increments `attempts`. `now` defaults to the current time and
        must be timezone-aware (ValueError otherwise). Returns None if no due
        job is available; a backend may skip due jobs it cannot take without
        waiting (Postgres skips row-locked ones, D009), so None does not
        always mean the queue is empty.
        """
        ...

    def ack(self, job_id: uuid.UUID) -> None:
        """Mark a RUNNING job as SUCCEEDED.

        Raises KeyError if there is no such job and ValueError if it is not
        RUNNING. The check and the update are atomic: of several concurrent
        ack/fail calls on one claim of a job, exactly one succeeds. A late
        call from a worker whose job was requeued and claimed again since is
        not detected yet (DECISIONS.md D010, #24).
        """
        ...

    def fail(self, job_id: uuid.UUID, error: str, *, retry_at: datetime | None = None) -> Job:
        """Record a failure of a RUNNING job and return the updated job.

        Sets `last_error` to `error`, then requeues the job (QUEUED) if
        attempts remain, otherwise marks it DEAD. `attempts` already counts
        the failed run (claim incremented it). Raises like `ack`, with the
        same atomicity.

        `retry_at` is when a requeued job becomes due again: it replaces
        `run_at`, so `claim` skips the job until `now >= retry_at`
        (`taskq.retry.Backoff` computes the delay, DECISIONS.md D012). None
        keeps `run_at`, so the job is due again at once. A job that goes DEAD
        keeps its `run_at` either way. `retry_at` must be timezone-aware
        (ValueError otherwise, checked before anything changes).
        """
        ...

    def get(self, job_id: uuid.UUID) -> Job | None: ...


class InMemoryBackend:
    """Thread-safe in-memory backend. Not durable; for tests and local dev."""

    def __init__(self) -> None:
        self._jobs: dict[uuid.UUID, Job] = {}
        self._lock = threading.Lock()

    def enqueue(self, job: Job) -> Job:
        with self._lock:
            self._jobs[job.id] = job
        return job

    def claim(self, queue: str = "default", now: datetime | None = None) -> Job | None:
        now = _require_aware_now(now)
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
            return job

    def ack(self, job_id: uuid.UUID) -> None:
        with self._lock:
            job = self._require_running(job_id)
            job.status = JobStatus.SUCCEEDED

    def fail(self, job_id: uuid.UUID, error: str, *, retry_at: datetime | None = None) -> Job:
        if retry_at is not None:
            _require_aware(retry_at, "retry_at")
        with self._lock:
            job = self._require_running(job_id)
            job.last_error = error
            if job.attempts >= job.max_attempts:
                job.status = JobStatus.DEAD
            else:
                job.status = JobStatus.QUEUED
                if retry_at is not None:
                    job.run_at = retry_at
            return job

    def get(self, job_id: uuid.UUID) -> Job | None:
        with self._lock:
            return self._jobs.get(job_id)

    def _require_running(self, job_id: uuid.UUID) -> Job:
        job = self._jobs.get(job_id)
        if job is None:
            raise KeyError(f"unknown job {job_id}")
        if job.status is not JobStatus.RUNNING:
            raise ValueError(f"job {job_id} is not running (status is {job.status})")
        return job
