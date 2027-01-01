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
from collections import Counter
from collections.abc import Iterable
from datetime import UTC, datetime, timedelta
from typing import Protocol

from taskq.job import Job, JobStatus, _require_aware, _require_aware_now, require_storable_queue
from taskq.ratelimit import RateLimit, advance, change_limit, refill, token_due_at, try_take

# How long a claim lasts unless the caller asks for another timeout. It is how
# long a crashed worker's job waits before it is retried. A claim that is not
# extended (`extend_claim`, which a `Worker` does while its handler runs, D047)
# and outlives the timeout is reaped and run again by another worker
# (at-least-once, D002), so a caller that drives claims by hand should keep the
# timeout above its longest run or extend the claim.
DEFAULT_VISIBILITY_TIMEOUT = timedelta(minutes=5)

# `last_error` of a job whose claim expired, the same in every backend.
CLAIM_EXPIRED_ERROR = "claim expired: the job was not acked or failed before its visibility timeout"

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


class ClaimLostError(ValueError):
    """`ack`/`fail` was called with a claim that is no longer current.

    The job exists but is not RUNNING under the caller's claim: it was never
    claimed, it was already finished, or the claim expired and the job was
    reaped (and maybe claimed again by another worker) (DECISIONS.md D013).
    Nothing was changed. A subclass of ValueError, which `ack`/`fail` raised
    for "not RUNNING" before claims had an identity.
    """


class NotDeadError(ValueError):
    """`redrive` was called on a job that is not DEAD.

    The job exists, but it is queued, running or succeeded, so there is
    nothing to re-drive. Nothing was changed. A subclass of ValueError, so a
    caller can tell it from the ValueError a naive `now` raises
    (DECISIONS.md D015).
    """


@dataclasses.dataclass(frozen=True)
class ClaimResult:
    """What `claim_or_next_token` found: a job, or how long a rate limit holds the queue.

    `job` is what `claim` would have returned. `next_token_at` is set only when
    the queue has a rate limit whose bucket held less than one token, and is the
    instant (UTC, on the workers' clock) at which it will hold one again. It says
    nothing about whether a job is due then. Both are None when there was simply
    nothing to claim.
    """

    job: Job | None = None
    next_token_at: datetime | None = None


class Backend(Protocol):
    """The storage contract every backend implements and the shared tests check.

    A method that takes a queue name without a `Job` (`claim`, `claim_or_next_token`,
    `list_dead`, `redrive_dead`, `set_rate_limit`, `get_rate_limit`, `stats` and
    `oldest_due_age`) raises ValueError, before it reads or changes anything, for a
    name Postgres cannot store: one with a NUL or a lone surrogate, the rule `Job`
    applies to its queue (D038, D044). A `None` filter means every queue and is fine.
    """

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
        """Atomically take the first due QUEUED job and mark it RUNNING.

        Due means `run_at <= now`. Among due jobs the highest `priority` goes
        first; equal priorities go to the earliest `run_at`, then to the job
        created first (DECISIONS.md D020). A job that is not due yet never
        blocks a due one, whatever its priority. Increments `attempts`. `now`
        defaults to the current time and must be timezone-aware (ValueError
        otherwise). Returns None if no due job is available; a backend may skip
        due jobs it cannot take without waiting (Postgres skips row-locked
        ones, D009), so None does not always mean the queue is empty.

        The returned job carries a new `claim_id`, which `ack`/`fail` check,
        and `locked_until = now + visibility_timeout`, after which `reap` may
        return the job to the queue (D013). `visibility_timeout` must be
        positive (ValueError otherwise).

        If the queue has a rate limit (`set_rate_limit`), a claim also takes one
        token from the queue's bucket, refilled to `now` first, and returns None
        when the bucket holds less than one token. The token and the job are
        taken together: a job is returned only with a token, and a token is
        spent only when a job is returned, so an empty bucket never consumes a
        due job and an empty queue never drains the bucket. Every claim costs a
        token, including one that retries a failed or reaped job (D026).
        """
        ...

    def claim_or_next_token(
        self,
        queue: str = "default",
        now: datetime | None = None,
        *,
        visibility_timeout: timedelta = DEFAULT_VISIBILITY_TIMEOUT,
    ) -> ClaimResult:
        """`claim`, but also say when to come back if the rate limit refused.

        Claims exactly as `claim` does, with the same arguments and errors. When
        the queue's bucket holds less than one token at `now`, the result has no
        job and `next_token_at` is when the token will be there, computed from
        the same bucket state that refused (D028). A claim at `next_token_at` is
        not refused for lack of a token unless the bucket changed meanwhile
        (another claim took the token, or the limit was set again). `claim` is
        this method's `.job`.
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

    def extend_claim(
        self,
        job: Job,
        *,
        now: datetime | None = None,
        visibility_timeout: timedelta = DEFAULT_VISIBILITY_TIMEOUT,
    ) -> Job:
        """Push a running job's claim out to `now + visibility_timeout`; return the job.

        This is the heartbeat of a worker whose handler outlives one timeout
        (D047). `job` is the job `claim` returned; its `id` and `claim_id` are
        used, and the claim keeps its identity, so `job` can still be passed to
        `ack`/`fail`. The claim only ever moves later: if `now +
        visibility_timeout` is not after the current `locked_until` (a shorter
        timeout, or a clock that went backwards), nothing changes and the
        returned job shows the unchanged `locked_until`.

        Raises KeyError if there is no such job and ClaimLostError if the job
        is not RUNNING under that claim, exactly as `ack` does, and changes
        nothing then. A claim whose `locked_until` has passed but that `reap`
        has not taken yet is still current and can be extended, as it can still
        be acked (D013). The check and the update are atomic: of a concurrent
        `extend_claim` and `reap` on one claim, whichever comes second sees the
        other's result, so a claim is either extended or reaped, never both.
        `now` defaults to the current time on the workers' clock and must be
        timezone-aware, and `visibility_timeout` positive (ValueError
        otherwise, checked before anything changes).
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

    def list_dead(self, queue: str | None = None, limit: int = 100) -> list[Job]:
        """Return DEAD jobs, the most recently died first, at most `limit` of them.

        With `queue`, only that queue's jobs; without, every queue's. Order is
        by when the job last changed, which for a DEAD job is when it ran out
        of attempts (`fail` or `reap`) or was stored as DEAD, newest first;
        jobs that died in one `reap` call are ordered by id, so the order is
        the same in every backend. Jobs that are not DEAD are never returned.
        `limit` must be at least 1 (ValueError otherwise). The list is a
        snapshot: jobs may be re-driven the moment after it is read
        (DECISIONS.md D015).
        """
        ...

    def redrive(self, job_id: uuid.UUID, *, now: datetime | None = None) -> Job:
        """Move a DEAD job back to QUEUED with a fresh set of attempts; return it.

        `attempts` becomes 0 and `run_at` becomes `now`, so the job is due at
        once; `last_error` is kept as history until the next failure
        replaces it, and the job keeps its id, payload, queue and
        idempotency key. `now` defaults to the current time and must be
        timezone-aware (ValueError otherwise, checked before anything
        changes). Raises KeyError if there is no such job and NotDeadError (a
        ValueError) if it is not DEAD, changing nothing. The check and the
        update are atomic: of several concurrent calls on one job, exactly one
        succeeds (DECISIONS.md D010, D015).
        """
        ...

    def redrive_dead(
        self, queue: str | None = None, limit: int = 100, *, now: datetime | None = None
    ) -> int:
        """Re-drive up to `limit` DEAD jobs, newest first; return how many were re-driven.

        Each gets what `redrive` does to one job: QUEUED, `attempts` 0, `run_at`
        `now`, with `last_error` and everything else kept. With `queue`, only
        that queue's jobs; without, every queue's. The jobs picked are the
        first `limit` of `list_dead`'s order. Sharing one `run_at`, they are
        claimed by priority and then by when they were created (D020).

        `limit` must be at least 1 and `now` timezone-aware (ValueError
        otherwise, checked before anything changes). `now` defaults to the
        current time on the workers' clock.

        Each death is re-driven by only one of several concurrent
        `redrive_dead` and `redrive` calls (a job that then runs and dies again
        can be taken by another). A backend may skip jobs it cannot
        take without waiting (Postgres skips row-locked ones), so a result
        below `limit`, even 0, does not mean that no dead job is left
        (DECISIONS.md D039).
        """
        ...

    def set_rate_limit(
        self, queue: str, limit: RateLimit | None, *, now: datetime | None = None
    ) -> None:
        """Cap how fast `claim` hands out jobs from `queue`, or lift the cap with None.

        A queue that has no limit yet gets a full bucket: `limit.burst` jobs can
        be claimed at once. Replacing a limit keeps the bucket's tokens, brought
        up to date under the old limit and cut down to the new burst, so setting
        the same limit again (say, at every application start) does not hand out
        a fresh burst, and raising a limit does not top the bucket up. Clearing
        a limit and setting one later starts full again. `now` defaults to the
        current time on the workers' clock and must be timezone-aware
        (ValueError otherwise, checked before anything changes). The limit
        applies to every worker of the queue, in every process (DECISIONS.md D026).
        """
        ...

    def get_rate_limit(self, queue: str) -> RateLimit | None:
        """The queue's rate limit, or None if it has none."""
        ...

    def stats(self, queue: str | None = None) -> dict[str, dict[JobStatus, int]]:
        """Count jobs by status for each queue: `{queue: {status: count}}`.

        With `queue`, only that queue's jobs are counted; without, every
        queue's, listed in name order. Each queue in the result has every
        JobStatus, with 0 for a status none of its jobs has. A queue with no
        jobs is absent (the result is `{}` if nothing is counted), whether or
        not it has a rate limit.

        Statuses are as stored: QUEUED includes jobs that are not due yet, and
        RUNNING includes jobs whose claim has expired but that `reap` has not
        returned yet. The counts are one snapshot, so a job that changes status
        during the call is counted exactly once (DECISIONS.md D029).
        """
        ...

    def oldest_due_age(self, queue: str, now: datetime | None = None) -> timedelta | None:
        """How long the oldest due job in `queue` has been due, or None if none is due.

        That is `now - run_at` for the earliest `run_at` among the queue's
        QUEUED jobs with `run_at <= now`, whatever their priority, so it need
        not be the job `claim` would take next. A rate limit does not change
        the answer: it limits how fast jobs are handed out, not which are
        waiting. `now` defaults to the current time on the workers' clock and
        must be timezone-aware (ValueError otherwise). Changes nothing.

        The age counts from `run_at`, not from when the job was enqueued: a
        retry delayed by `fail(retry_at=...)` counts from `retry_at`, and a
        re-driven job from its re-drive. A job requeued by `reap`, or by `fail`
        without `retry_at`, keeps its `run_at`, so its age includes the time it
        spent running (DECISIONS.md D034).

        For several queues at one instant, with 0 instead of None, see the
        module-level `oldest_due_ages` (D046).
        """
        ...

    def get(self, job_id: uuid.UUID) -> Job | None: ...

    def ping(self) -> None:
        """Return if the backend's storage can be reached; raise any `Exception` if it cannot.

        A cheap liveness check of the storage for a readiness probe (the admin
        API's `GET /readyz`, D050): it reads or writes no job and changes nothing.
        It must not wait longer than a bounded time on an unresponsive store, so
        that a probe cannot hold a caller's thread for long (`PostgresBackend`
        gives up after `ping_timeout` seconds).
        """
        ...


def oldest_due_ages(
    backend: Backend, queues: Iterable[str], now: datetime | None = None
) -> dict[str, timedelta]:
    """`backend.oldest_due_age` for each of `queues`, in their order; 0 where no job is due.

    The command line and the admin API both report the age of every queue that
    `stats()` lists (D046), as a number: a queue whose jobs are all running or
    scheduled for later has nothing waiting, which is an age of zero here and
    None in `oldest_due_age`. One `now` is used for every queue, so the ages
    describe one instant. One probe per queue, so pass names you already have
    (the keys of a `stats()` result) and not a fresh `stats()`, which reads the
    whole jobs table (D029, D034).
    """
    now = _require_aware_now(now)
    ages = {}
    for queue in queues:
        age = backend.oldest_due_age(queue, now)
        ages[queue] = timedelta(0) if age is None else age
    return ages


def _require_limit(limit: int) -> None:
    if limit < 1:
        raise ValueError("limit must be at least 1")


def _stats_from_counts(
    counts: Iterable[tuple[str, str, int]],
) -> dict[str, dict[JobStatus, int]]:
    """`Backend.stats`'s result from (queue, status, count) triples, one per pair with jobs."""
    stats: dict[str, dict[JobStatus, int]] = {}
    for queue, status, count in sorted(counts):
        stats.setdefault(queue, dict.fromkeys(JobStatus, 0))[JobStatus(status)] = count
    return stats


def _due_age(run_at: datetime, now: datetime) -> timedelta:
    """`now - run_at` as elapsed time; negative if `run_at` is after `now`.

    Each is measured from one instant in UTC, because Python subtracts two
    datetimes that share a tzinfo by their wall clocks, which is wrong across a
    daylight saving change. Converting both to UTC first would overflow for a
    `run_at` near `datetime.max`.
    """
    return (now - _EPOCH) - (run_at - _EPOCH)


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


def _reset_dead_job(job: Job, now: datetime) -> None:
    """What a re-drive does to a DEAD job (D015)."""
    job.status = JobStatus.QUEUED
    job.attempts = 0
    job.run_at = now


@dataclasses.dataclass
class _Bucket:
    """A queue's limit and its token bucket's state (see taskq.ratelimit)."""

    limit: RateLimit
    tokens: float
    last: datetime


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
        # When each job last changed, as a counter (the in-memory `updated_at`
        # of PostgresBackend): list_dead orders by it. Jobs changed by one call
        # share a value, as they share `now()` in one UPDATE statement. Every
        # method that stores or changes a job must call `_touch`.
        self._changed: dict[uuid.UUID, int] = {}
        self._changes = 0
        self._buckets: dict[str, _Bucket] = {}

    def enqueue(self, job: Job) -> Job:
        with self._lock:
            if job.idempotency_key is not None:
                # A linear scan, which keeps the reference backend obviously
                # correct; it holds test-sized job counts, so O(n) is fine.
                for stored in self._jobs.values():
                    if (stored.queue, stored.idempotency_key) == (job.queue, job.idempotency_key):
                        return dataclasses.replace(stored)
            self._jobs[job.id] = dataclasses.replace(job)
            self._touch(job)
        return job

    def claim(
        self,
        queue: str = "default",
        now: datetime | None = None,
        *,
        visibility_timeout: timedelta = DEFAULT_VISIBILITY_TIMEOUT,
    ) -> Job | None:
        return self.claim_or_next_token(queue, now, visibility_timeout=visibility_timeout).job

    def claim_or_next_token(
        self,
        queue: str = "default",
        now: datetime | None = None,
        *,
        visibility_timeout: timedelta = DEFAULT_VISIBILITY_TIMEOUT,
    ) -> ClaimResult:
        require_storable_queue(queue)
        now = _require_aware_now(now)
        locked_until = _claim_expiry(now, visibility_timeout)
        with self._lock:
            bucket = self._buckets.get(queue)
            if bucket is not None:
                # Refill and take on a copy: the stored bucket changes only once
                # a job is actually handed out.
                tokens = refill(bucket.tokens, bucket.last, now, bucket.limit)
                granted, tokens = try_take(tokens, bucket.limit)
                if not granted:
                    due_at = token_due_at(bucket.tokens, bucket.last, bucket.limit)
                    return ClaimResult(next_token_at=due_at)
            due = [
                j
                for j in self._jobs.values()
                if j.queue == queue and j.status is JobStatus.QUEUED and j.run_at <= now
            ]
            if not due:
                return ClaimResult()
            if bucket is not None:
                bucket.tokens, bucket.last = tokens, advance(bucket.last, now)
            job = min(due, key=lambda j: (-j.priority, j.run_at, j.created_at))
            job.status = JobStatus.RUNNING
            job.attempts += 1
            job.claim_id = uuid.uuid4()
            job.locked_until = locked_until
            self._touch(job)
            return ClaimResult(job=dataclasses.replace(job))

    def ack(self, job: Job) -> None:
        with self._lock:
            stored = self._require_claim(job)
            _release_claim(stored, JobStatus.SUCCEEDED)
            self._touch(stored)

    def extend_claim(
        self,
        job: Job,
        *,
        now: datetime | None = None,
        visibility_timeout: timedelta = DEFAULT_VISIBILITY_TIMEOUT,
    ) -> Job:
        now = _require_aware_now(now)
        locked_until = _claim_expiry(now, visibility_timeout)
        with self._lock:
            stored = self._require_claim(job)
            if stored.locked_until is None or locked_until > stored.locked_until:
                stored.locked_until = locked_until
            self._touch(stored)
            return dataclasses.replace(stored)

    def fail(self, job: Job, error: str, *, retry_at: datetime | None = None) -> Job:
        if retry_at is not None:
            _require_aware(retry_at, "retry_at")
        with self._lock:
            stored = self._require_claim(job)
            _end_failed_attempt(stored, error)
            if stored.status is JobStatus.QUEUED and retry_at is not None:
                stored.run_at = retry_at
            self._touch(stored)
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
            self._touch(*expired)
            return len(expired)

    def list_dead(self, queue: str | None = None, limit: int = 100) -> list[Job]:
        require_storable_queue(queue)
        _require_limit(limit)
        with self._lock:
            return [dataclasses.replace(j) for j in self._newest_dead(queue, limit)]

    def redrive(self, job_id: uuid.UUID, *, now: datetime | None = None) -> Job:
        now = _require_aware_now(now)
        with self._lock:
            stored = self._jobs.get(job_id)
            if stored is None:
                raise KeyError(f"unknown job {job_id}")
            if stored.status is not JobStatus.DEAD:
                raise NotDeadError(f"job {job_id} is not dead (status is {stored.status})")
            _reset_dead_job(stored, now)
            self._touch(stored)
            return dataclasses.replace(stored)

    def redrive_dead(
        self, queue: str | None = None, limit: int = 100, *, now: datetime | None = None
    ) -> int:
        require_storable_queue(queue)
        _require_limit(limit)
        now = _require_aware_now(now)
        with self._lock:
            jobs = self._newest_dead(queue, limit)
            for job in jobs:
                _reset_dead_job(job, now)
            self._touch(*jobs)
            return len(jobs)

    def set_rate_limit(
        self, queue: str, limit: RateLimit | None, *, now: datetime | None = None
    ) -> None:
        require_storable_queue(queue)
        now = _require_aware_now(now)
        with self._lock:
            if limit is None:
                self._buckets.pop(queue, None)
                return
            bucket = self._buckets.get(queue)
            if bucket is None:
                self._buckets[queue] = _Bucket(limit, float(limit.burst), now)
            else:
                tokens, last = change_limit(bucket.tokens, bucket.last, now, bucket.limit, limit)
                self._buckets[queue] = _Bucket(limit, tokens, last)

    def get_rate_limit(self, queue: str) -> RateLimit | None:
        require_storable_queue(queue)
        with self._lock:
            bucket = self._buckets.get(queue)
            return None if bucket is None else bucket.limit

    def stats(self, queue: str | None = None) -> dict[str, dict[JobStatus, int]]:
        require_storable_queue(queue)
        with self._lock:
            counts = Counter(
                (j.queue, j.status)
                for j in self._jobs.values()
                if queue is None or j.queue == queue
            )
        return _stats_from_counts((name, status, n) for (name, status), n in counts.items())

    def oldest_due_age(self, queue: str, now: datetime | None = None) -> timedelta | None:
        require_storable_queue(queue)
        now = _require_aware_now(now)
        with self._lock:
            # Due is an age of zero or more: _due_age compares instants, not wall clocks.
            return max(
                (
                    age
                    for j in self._jobs.values()
                    if j.queue == queue
                    and j.status is JobStatus.QUEUED
                    and (age := _due_age(j.run_at, now)) >= timedelta(0)
                ),
                default=None,
            )

    def get(self, job_id: uuid.UUID) -> Job | None:
        with self._lock:
            job = self._jobs.get(job_id)
            return None if job is None else dataclasses.replace(job)

    def ping(self) -> None:
        """Memory is always reachable, so there is nothing to check."""

    def _newest_dead(self, queue: str | None, limit: int) -> list[Job]:
        """The stored DEAD jobs in `list_dead`'s order. Hold the lock."""
        dead = [
            j
            for j in self._jobs.values()
            if j.status is JobStatus.DEAD and (queue is None or j.queue == queue)
        ]
        dead.sort(key=lambda j: (-self._changed[j.id], j.id))
        return dead[:limit]

    def _touch(self, *jobs: Job) -> None:
        """Record that `jobs` changed, all at the same instant. Hold the lock."""
        self._changes += 1
        for job in jobs:
            self._changed[job.id] = self._changes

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
