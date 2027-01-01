"""Postgres storage backend.

Jobs live in the `taskq_jobs` table created by `taskq.migrate` (DECISIONS.md
D006). Run the migrations before using the backend; it does not create tables
itself.

Each operation opens its own short-lived connection from `conninfo`, so one
`PostgresBackend` can be shared by many threads (see DECISIONS.md D007).
`enqueue` can instead run on a connection the caller passes in, so the job is
inserted in the caller's transaction and commits or rolls back with their
own writes (D001). A job with an `idempotency_key` already used in its queue
is not inserted again: `INSERT … ON CONFLICT DO NOTHING` skips it and
`enqueue` returns the stored job instead (D014).

`claim` takes the first due job (highest priority, then oldest) in one
statement, locking it with `FOR UPDATE SKIP LOCKED` so concurrent workers each
get a different job without waiting on each other (D009, D020). On a queue
with a rate limit it first locks the queue's token bucket row, so those claims
take turns (D026). `ack` and
`fail` finish a claimed job with one conditional
`UPDATE … WHERE status = 'running' AND claim_id = …`, so of two concurrent
calls on the same claim exactly one wins (D010), and a worker whose claim
expired cannot finish a job it no longer holds. `reap` returns jobs
whose claim expired to the queue (D013), and `extend_claim` pushes a running
job's expiry out so a long handler is not reaped (D047).
"""

from __future__ import annotations

import logging
import selectors
import time
import uuid
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

import psycopg
from psycopg import pq
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from taskq.backend import (
    CLAIM_EXPIRED_ERROR,
    DEFAULT_VISIBILITY_TIMEOUT,
    ClaimLostError,
    ClaimResult,
    NotDeadError,
    _claim_expiry,
    _due_age,
    _require_limit,
    _stats_from_counts,
)
from taskq.job import Job, JobStatus, _require_aware, _require_aware_now, require_storable_queue
from taskq.ratelimit import RateLimit, advance, change_limit, refill, token_due_at, try_take

if TYPE_CHECKING:
    from taskq.backend import Backend

logger = logging.getLogger(__name__)

# The columns that make up a Job, in one place: _INSERT writes them, every
# statement that reads a job back (SELECT, RETURNING) uses this list, and
# _job_from_row reads it.
_JOB_COLUMNS = (
    "id, queue, task, payload, status, attempts, max_attempts, last_error, run_at, created_at,"
    " claim_id, locked_until, idempotency_key, priority"
)

_VALUES = """
    VALUES
        (%(id)s, %(queue)s, %(task)s, %(payload)s, %(status)s, %(attempts)s,
         %(max_attempts)s, %(last_error)s, %(run_at)s, %(created_at)s,
         %(claim_id)s, %(locked_until)s, %(idempotency_key)s, %(priority)s)
"""

# Idempotent insert (DECISIONS.md D014). No conflict target, so every unique
# index is an arbiter: a job whose key (taskq_jobs_idempotency_key_idx) or id
# (the primary key) is already taken is skipped, not an error, and the caller's
# transaction is not aborted. Naming only the key index would let two racing
# enqueues of the same Job object pass the key check and then fail on the
# primary key. If another transaction has inserted the same key or id and not
# yet committed, the INSERT waits for it: it is skipped if that transaction
# commits and goes ahead if it rolls back. RETURNING gives a row only when this
# INSERT stored the job.
_INSERT_UNLESS_TAKEN = f"""
    INSERT INTO taskq_jobs ({_JOB_COLUMNS})
    {_VALUES}
    ON CONFLICT DO NOTHING
    RETURNING id
"""

# The job an idempotent insert was skipped for. A separate statement because,
# under READ COMMITTED, one that started before the conflicting row committed
# could not see it; this one takes a new snapshot that can.
_SELECT_BY_KEY = f"""
    SELECT {_JOB_COLUMNS}
    FROM taskq_jobs
    WHERE queue = %(queue)s AND idempotency_key = %(idempotency_key)s
"""

# Used only when the idempotent insert was skipped but no job holds the key:
# the id was taken, or the key's job was deleted between the two statements.
# Without ON CONFLICT, a duplicate id raises UniqueViolation, as enqueue always
# has, and a key that is free again is simply stored.
_INSERT = f"""
    INSERT INTO taskq_jobs ({_JOB_COLUMNS})
    {_VALUES}
"""

_SELECT_BY_ID = f"""
    SELECT {_JOB_COLUMNS}
    FROM taskq_jobs
    WHERE id = %s
"""


# One statement, so the claim is atomic without an explicit transaction
# (DECISIONS.md D009):
# - The subquery finds the first due queued job (highest priority, then oldest)
#   through taskq_jobs_claim_idx (its WHERE and ORDER BY match the partial
#   index, D006, D020) and locks it.
#   SKIP LOCKED makes it pass over rows other claims have locked instead of
#   waiting for them, so concurrent claims each take a different job.
# - `id = (subquery)` makes the subquery a scalar InitPlan that runs exactly
#   once. `id IN (subquery)` could be planned as a join that re-runs the
#   LIMIT 1 subquery and locks (and claims) more than one row.
# - Under READ COMMITTED, FOR UPDATE re-checks the WHERE clause against the
#   newest version of a row it locks, so a job another worker claimed and
#   committed since our snapshot no longer matches `status = 'queued'`.
# - claim_id and locked_until come from the caller (D013): a fresh id for this
#   claim, and when it expires on the workers' clock.
_CLAIM = f"""
    UPDATE taskq_jobs
    SET status = 'running', attempts = attempts + 1,
        claim_id = %(claim_id)s, locked_until = %(locked_until)s, updated_at = now()
    WHERE id = (
        SELECT id
        FROM taskq_jobs
        WHERE queue = %(queue)s AND status = 'queued' AND run_at <= %(now)s
        ORDER BY priority DESC, run_at, created_at
        LIMIT 1
        FOR UPDATE SKIP LOCKED
    )
    RETURNING {_JOB_COLUMNS}
"""


# ack and fail are compare-and-set updates (DECISIONS.md D010, D013): the
# `status = 'running' AND claim_id = …` condition and the write happen in one
# statement, so a claim can only be finished once, and only by its holder: a
# reaped job has no claim_id, and a re-claimed one has a different one. Both
# clear the claim, as the job leaves RUNNING. Under READ COMMITTED, an UPDATE
# that finds the row locked by a concurrent ack/fail/reap waits for it, then
# re-checks the WHERE clause against the committed result; the loser matches no
# row instead of overwriting the winner. When no row matches, the caller reads
# the job back only to explain why (unknown id, or the claim is no longer current).
# ack returns None, so _ACK returns only the columns its log line needs.
_ACK = """
    UPDATE taskq_jobs
    SET status = 'succeeded', claim_id = NULL, locked_until = NULL, updated_at = now()
    WHERE id = %(id)s AND status = 'running' AND claim_id = %(claim_id)s
    RETURNING queue, task, attempts
"""

# extend_claim (D047) is a compare-and-set like ack and fail, with the same WHERE,
# so it too matches nothing for a claim that is no longer current. Of a concurrent
# extend and reap on one row, the second to lock it re-checks the WHERE under READ
# COMMITTED: a reap that comes second skips a row the extend holds (SKIP LOCKED)
# and, once the extend has committed, finds `locked_until` in the future; an
# extend that comes second finds the job no longer running under that claim. GREATEST
# keeps the claim from ever moving earlier.
_EXTEND = f"""
    UPDATE taskq_jobs
    SET locked_until = GREATEST(locked_until, %(locked_until)s), updated_at = now()
    WHERE id = %(id)s AND status = 'running' AND claim_id = %(claim_id)s
    RETURNING {_JOB_COLUMNS}
"""

# `attempts` was incremented by the claim, so it already counts this run:
# the job is dead once it has been tried max_attempts times. Column references
# on the right of SET read the row before the update, so both CASEs see the
# same `attempts`. A requeued job is due again at `retry_at` (retry backoff,
# DECISIONS.md D012), or at once if it is NULL; a dead job keeps its run_at.
# The cast gives a NULL `retry_at` a type, so COALESCE does not depend on
# how the driver sends an untyped None.
_FAIL = f"""
    UPDATE taskq_jobs
    SET status = CASE WHEN attempts >= max_attempts THEN 'dead' ELSE 'queued' END,
        run_at = CASE
            WHEN attempts >= max_attempts THEN run_at
            ELSE COALESCE(%(retry_at)s::timestamptz, run_at)
        END,
        last_error = %(error)s,
        claim_id = NULL,
        locked_until = NULL,
        updated_at = now()
    WHERE id = %(id)s AND status = 'running' AND claim_id = %(claim_id)s
    RETURNING {_JOB_COLUMNS}
"""

# Reap (D013): every running job whose claim expired by `now` (the workers'
# clock, like locked_until) counts as a failed attempt, decided by the same
# CASE as _FAIL. run_at is kept: a reaped job is due again at once.
# - The subquery finds the expired claims through taskq_jobs_reap_idx and
#   locks them. SKIP LOCKED passes over rows another session holds: a
#   concurrent reap's, or an ack/fail in flight. Without it, two reaps lock
#   their many rows in no fixed order and can deadlock; a skipped row that is
#   still expired is reaped by the next call.
# - Under READ COMMITTED, FOR UPDATE re-checks the WHERE against the newest
#   version of each row it locks, so a job finished since our snapshot, or
#   already reaped and claimed again (new locked_until), is left alone. The
#   locks are held until the UPDATE commits, so nothing changes the rows in
#   between.
_REAP = """
    UPDATE taskq_jobs
    SET status = CASE WHEN attempts >= max_attempts THEN 'dead' ELSE 'queued' END,
        last_error = %(error)s,
        claim_id = NULL,
        locked_until = NULL,
        updated_at = now()
    WHERE id IN (
        SELECT id
        FROM taskq_jobs
        WHERE status = 'running' AND locked_until <= %(now)s
        FOR UPDATE SKIP LOCKED
    )
    RETURNING id, queue, task, attempts, status
"""

# list_dead (D015): the newest dead jobs first. Without a queue filter the
# WHERE and ORDER BY match taskq_jobs_dead_idx, so Postgres reads the first
# `limit` entries off the index without sorting. `id` makes the order total:
# jobs that died in one reap share an updated_at. With a queue, the same index
# is read in the same order and other queues' jobs are skipped; dead jobs are
# few compared with the table, which is what makes that cheap enough.
# Which jobs list_dead returns and redrive_dead picks, in one place.
_NEWEST_DEAD = """
    FROM taskq_jobs
    WHERE status = 'dead' AND (%(queue)s::text IS NULL OR queue = %(queue)s::text)
    ORDER BY updated_at DESC, id
    LIMIT %(limit)s
"""
_LIST_DEAD = f"SELECT {_JOB_COLUMNS} {_NEWEST_DEAD}"

# redrive (D015): a compare-and-set like ack and fail (D010). A dead job holds
# no claim, so claim_id and locked_until are already NULL. last_error stays.
# `now` is the workers' clock, like run_at everywhere else (D009).
_RESET_DEAD = "status = 'queued', attempts = 0, run_at = %(now)s, updated_at = now()"
_REDRIVE = f"""
    UPDATE taskq_jobs
    SET {_RESET_DEAD}
    WHERE id = %(id)s AND status = 'dead'
    RETURNING {_JOB_COLUMNS}
"""

# redrive_dead (D039): _REDRIVE's change to up to `limit` dead jobs, in one
# statement. The subquery picks them in list_dead's order and locks them; SKIP
# LOCKED passes over rows another re-drive holds, so concurrent calls take
# different jobs and never wait on each other. ARRAY(...) makes it an InitPlan,
# which runs exactly once. `id IN (subquery)` can be planned as a join that
# re-runs the LIMIT and, since each run sees past the rows already updated,
# re-drives more than `limit` jobs (as with _CLAIM, D009).
_REDRIVE_DEAD = f"""
    UPDATE taskq_jobs
    SET {_RESET_DEAD}
    WHERE id = ANY(ARRAY(SELECT id {_NEWEST_DEAD} FOR UPDATE SKIP LOCKED))
    RETURNING id, queue, task
"""

# stats (D029): one statement, so one snapshot, and a job that changes status
# meanwhile is counted once. No index serves it (the partial indexes on status
# hold only queued, running or dead rows), so it reads the whole table.
_STATS = """
    SELECT queue, status, count(*)
    FROM taskq_jobs
    WHERE %(queue)s::text IS NULL OR queue = %(queue)s::text
    GROUP BY queue, status
"""

# oldest_due_age (D034). The claim index orders a queue's jobs by priority before
# run_at, so the oldest due job can be behind any number of newer jobs of higher
# priority. Within one priority, though, the index is ordered by run_at: the
# first entry of each priority is that priority's oldest, and the answer is the
# oldest of those that is due. The recursive CTE reads just those entries, one
# index probe for the highest priority and one to step down to each lower one,
# so the cost grows with the number of different priorities among the queue's
# queued jobs, not with the number of jobs. It is one statement, so one snapshot.
_OLDEST_DUE = """
    WITH RECURSIVE heads AS (
        (
            SELECT priority, run_at
            FROM taskq_jobs
            WHERE queue = %(queue)s AND status = 'queued'
            ORDER BY priority DESC, run_at
            LIMIT 1
        )
        UNION ALL
        SELECT below.priority, below.run_at
        FROM heads
        CROSS JOIN LATERAL (
            SELECT priority, run_at
            FROM taskq_jobs
            WHERE queue = %(queue)s AND status = 'queued' AND priority < heads.priority
            ORDER BY priority DESC, run_at
            LIMIT 1
        ) AS below
    )
    SELECT min(run_at) FROM heads WHERE run_at <= %(now)s
"""

_SELECT_STATUS = """
    SELECT status
    FROM taskq_jobs
    WHERE id = %s
"""

# Rate limits (D026). One row per limited queue in taskq_rate_limits holds the
# limit and the token bucket's state; the arithmetic is taskq.ratelimit's, in
# Python, so there is one copy of it (D021, D012).
_HAS_LIMIT = "SELECT 1 FROM taskq_rate_limits WHERE queue = %s"

_SELECT_LIMIT = "SELECT rate, burst FROM taskq_rate_limits WHERE queue = %s"

# Locking the bucket row is what makes a claim on a limited queue take its token
# and its job together: claims on that queue wait here for each other, and the
# row is always locked before any job row, so every claim takes locks in the same
# order and cannot deadlock with another.
_LOCK_BUCKET = """
    SELECT rate, burst, tokens, last
    FROM taskq_rate_limits
    WHERE queue = %s
    FOR UPDATE
"""

_STORE_TOKENS = """
    UPDATE taskq_rate_limits
    SET tokens = %(tokens)s, last = %(last)s
    WHERE queue = %(queue)s
"""

_REPLACE_LIMIT = """
    UPDATE taskq_rate_limits
    SET rate = %(rate)s, burst = %(burst)s, tokens = %(tokens)s, last = %(last)s
    WHERE queue = %(queue)s
"""

# A new limit starts with a full bucket. DO NOTHING (not DO UPDATE) because a row
# that already exists must be locked and settled first (set_rate_limit).
_INSERT_LIMIT = """
    INSERT INTO taskq_rate_limits (queue, rate, burst, tokens, last)
    VALUES (%(queue)s, %(rate)s, %(burst)s, %(burst)s, %(now)s)
    ON CONFLICT (queue) DO NOTHING
    RETURNING queue
"""

_DELETE_LIMIT = "DELETE FROM taskq_rate_limits WHERE queue = %s"

# Seconds `PostgresBackend.ping` allows to connect and, separately, to run its query (D050).
DEFAULT_PING_TIMEOUT = 3
# An hour is far beyond any probe; libpq reads `connect_timeout` as a whole number of seconds.
MAX_PING_TIMEOUT = 3600


class PostgresBackend:
    """Backend that stores jobs in Postgres.

    `conninfo` is a libpq connection string or URL, e.g.
    `postgresql://user:pass@localhost:5432/app`. `ping_timeout` is the number of
    seconds `ping` allows for connecting and for its query (D050); an integer
    from 1 to `MAX_PING_TIMEOUT`, because libpq reads `connect_timeout` as a whole
    number of seconds and takes a fraction for 0, which means no limit.
    """

    def __init__(self, conninfo: str, *, ping_timeout: int = DEFAULT_PING_TIMEOUT) -> None:
        if (
            not isinstance(ping_timeout, int)
            or isinstance(ping_timeout, bool)
            or not 1 <= ping_timeout <= MAX_PING_TIMEOUT
        ):
            raise ValueError(
                f"ping_timeout must be a whole number of seconds from 1 to {MAX_PING_TIMEOUT}"
            )
        self._conninfo = conninfo
        self._ping_timeout = ping_timeout

    def enqueue(self, job: Job, *, conn: psycopg.Connection[Any] | None = None) -> Job:
        """Insert `job` and return it, or return the job that already has its key.

        See `Backend.enqueue` for idempotency keys. If a job with the same key
        exists in the queue, nothing is inserted and that job is returned as
        this connection sees it. If another transaction has inserted the key
        but not committed yet, this call waits for it to finish.

        Without `conn`, the insert is committed before this returns. With
        `conn`, it runs on that connection and is neither committed nor rolled
        back here: the job becomes visible to workers only when the caller
        commits, and disappears if the caller rolls back. (If `conn` is in
        autocommit mode and not inside `conn.transaction()`, there is no
        caller transaction and the insert commits immediately.)

        Raises `psycopg.errors.UniqueViolation` if a job with the same id
        exists and the job has no key, or a key no job has. (Re-enqueuing the
        same keyed `Job` returns the stored job, as for any used key.) On a
        caller's `conn`, that error aborts the caller's whole transaction, as
        any failed statement does in Postgres; wrap the call in
        `conn.transaction()` (a savepoint) to recover from it and continue.
        A duplicate idempotency key is not an error and does not abort the
        caller's transaction.

        Waiting on another transaction's key means two caller transactions
        that each enqueue several keyed jobs can deadlock if they use the same
        keys in different orders; Postgres then aborts one of them with
        `psycopg.errors.DeadlockDetected`. Enqueue keyed jobs in a consistent
        order (e.g. sorted by key) within a transaction. In a REPEATABLE READ
        or SERIALIZABLE transaction, a key committed by another transaction
        after this one's snapshot was taken raises
        `psycopg.errors.SerializationFailure`. Retry the whole transaction
        after either error.
        """
        if conn is None:
            with self._connect() as own:
                stored, inserted = _insert_or_find(own, job)
        else:
            stored, inserted = _insert_or_find(conn, job)
        in_caller_transaction = conn is not None
        # With a caller's connection this is logged before their commit, so the
        # job may still be rolled back.
        if inserted:
            logger.debug(
                "enqueued job",
                extra={
                    "job_id": str(job.id),
                    "queue": job.queue,
                    "task": job.task,
                    "in_caller_transaction": in_caller_transaction,
                },
            )
        else:
            # Names both jobs, so a key reused by mistake shows what it swallowed.
            logger.debug(
                "idempotency key already used; returning the existing job",
                extra={
                    "job_id": str(stored.id),
                    "queue": stored.queue,
                    "task": stored.task,
                    "idempotency_key": job.idempotency_key,
                    "requested_job_id": str(job.id),
                    "requested_task": job.task,
                    "in_caller_transaction": in_caller_transaction,
                },
            )
        return stored

    def get(self, job_id: uuid.UUID) -> Job | None:
        """Return the committed state of the job, or None if there is no such job."""
        with self._connect() as conn, conn.cursor(row_factory=dict_row) as cur:
            row = cur.execute(_SELECT_BY_ID, (job_id,)).fetchone()
        return None if row is None else _job_from_row(row)

    def claim(
        self,
        queue: str = "default",
        now: datetime | None = None,
        *,
        visibility_timeout: timedelta = DEFAULT_VISIBILITY_TIMEOUT,
    ) -> Job | None:
        """See `Backend.claim`. Postgres specifics (DECISIONS.md D009):

        - The claim is committed before this returns, and any number of
          threads or processes can claim from one queue at once without ever
          getting the same job.
        - Due jobs that another session holds a row lock on are skipped, not
          waited for, so None means "nothing claimable right now", not
          necessarily "queue empty".
        - `now` defaults to this process's clock, not the database's, and so
          does the claim's `locked_until` (D013).
        - A queue without a rate limit costs one extra read, of the limits table,
          and is otherwise a single statement. On a limited queue the claim runs
          in a transaction that locks the queue's bucket row first, so claims on
          that queue take turns (D026). A limit set or cleared while a claim is
          running applies from the next claim.
        """
        return self.claim_or_next_token(queue, now, visibility_timeout=visibility_timeout).job

    def claim_or_next_token(
        self,
        queue: str = "default",
        now: datetime | None = None,
        *,
        visibility_timeout: timedelta = DEFAULT_VISIBILITY_TIMEOUT,
    ) -> ClaimResult:
        """See `Backend.claim_or_next_token`; `claim` has the Postgres specifics.

        The next token's time comes out of the transaction that refused the
        claim, so it costs no further query (D028).
        """
        require_storable_queue(queue)
        now = _require_aware_now(now)
        params = {
            "queue": queue,
            "now": now,
            "claim_id": uuid.uuid4(),
            "locked_until": _claim_expiry(now, visibility_timeout),
        }
        with self._connect() as conn:
            if conn.execute(_HAS_LIMIT, (queue,)).fetchone() is None:
                row, next_token_at = _run_claim(conn, params), None
            else:
                row, next_token_at = _claim_limited(conn, params)
        if row is None:
            return ClaimResult(next_token_at=next_token_at)
        job = _job_from_row(row)
        logger.debug(
            "claimed job",
            extra={
                "job_id": str(job.id),
                "queue": job.queue,
                "task": job.task,
                "attempt": job.attempts,
            },
        )
        return ClaimResult(job=job)

    def ack(self, job: Job) -> None:
        """See `Backend.ack`. Committed before this returns."""
        with self._connect() as conn:
            row = conn.execute(_ACK, {"id": job.id, "claim_id": job.claim_id}).fetchone()
            if row is None:
                raise self._claim_lost_error(conn, job.id)
        queue, task, attempts = row
        logger.debug(
            "acked job",
            extra={"job_id": str(job.id), "queue": queue, "task": task, "attempt": attempts},
        )

    def extend_claim(
        self,
        job: Job,
        *,
        now: datetime | None = None,
        visibility_timeout: timedelta = DEFAULT_VISIBILITY_TIMEOUT,
    ) -> Job:
        """See `Backend.extend_claim`. Committed before this returns.

        `now` is on the workers' clock, like `claim`'s, because `locked_until`
        is (D013). Each call writes the row, and `locked_until` is in the reap
        index, so a heartbeat costs one index update; keep the interval a
        fraction of the timeout, not seconds (D047).
        """
        now = _require_aware_now(now)
        locked_until = _claim_expiry(now, visibility_timeout)
        params = {"id": job.id, "claim_id": job.claim_id, "locked_until": locked_until}
        with self._connect() as conn:
            with conn.cursor(row_factory=dict_row) as cur:
                row = cur.execute(_EXTEND, params).fetchone()
            if row is None:
                raise self._claim_lost_error(conn, job.id)
        extended = _job_from_row(row)
        logger.debug(
            "extended claim",
            extra={
                "job_id": str(extended.id),
                "queue": extended.queue,
                "task": extended.task,
                "attempt": extended.attempts,
            },
        )
        return extended

    def fail(self, job: Job, error: str, *, retry_at: datetime | None = None) -> Job:
        """See `Backend.fail`. Committed before this returns.

        `retry_at` is compared with `claim`'s `now`, so like `now` it is on
        the workers' clock, not the database's (D009).
        """
        if retry_at is not None:
            _require_aware(retry_at, "retry_at")
        params = {"id": job.id, "claim_id": job.claim_id, "error": error, "retry_at": retry_at}
        with self._connect() as conn:
            with conn.cursor(row_factory=dict_row) as cur:
                row = cur.execute(_FAIL, params).fetchone()
            if row is None:
                raise self._claim_lost_error(conn, job.id)
        failed = _job_from_row(row)
        extra = {
            "job_id": str(failed.id),
            "queue": failed.queue,
            "task": failed.task,
            "attempt": failed.attempts,
            "status": failed.status.value,
        }
        if failed.status is JobStatus.QUEUED:
            # When the retry is due. A DEAD job's run_at is its old schedule,
            # which would read like a retry time, so it is not logged.
            extra["retry_at"] = failed.run_at.isoformat()
        logger.debug("failed job", extra=extra)
        return failed

    def reap(self, now: datetime | None = None) -> int:
        """See `Backend.reap`. Committed before this returns.

        `now` is on the workers' clock, like `claim`'s, because `locked_until`
        is (D013). Each reaped job is logged at WARNING: it means a worker
        died or overran the visibility timeout.
        """
        now = _require_aware_now(now)
        with self._connect() as conn:
            rows = conn.execute(_REAP, {"now": now, "error": CLAIM_EXPIRED_ERROR}).fetchall()
        for job_id, queue, task, attempts, status in rows:
            logger.warning(
                "reaped job with an expired claim",
                extra={
                    "job_id": str(job_id),
                    "queue": queue,
                    "task": task,
                    "attempt": attempts,
                    "status": status,
                },
            )
        return len(rows)

    def list_dead(self, queue: str | None = None, limit: int = 100) -> list[Job]:
        """See `Backend.list_dead`. Reads committed state; `updated_at` is the database's clock."""
        require_storable_queue(queue)
        _require_limit(limit)
        with self._connect() as conn, conn.cursor(row_factory=dict_row) as cur:
            rows = cur.execute(_LIST_DEAD, {"queue": queue, "limit": limit}).fetchall()
        return [_job_from_row(row) for row in rows]

    def redrive(self, job_id: uuid.UUID, *, now: datetime | None = None) -> Job:
        """See `Backend.redrive`. Committed before this returns.

        `now` is the workers' clock, like `claim`'s, because it becomes the
        job's `run_at` (D009).
        """
        now = _require_aware_now(now)
        with self._connect() as conn:
            with conn.cursor(row_factory=dict_row) as cur:
                row = cur.execute(_REDRIVE, {"id": job_id, "now": now}).fetchone()
            if row is None:
                row = conn.execute(_SELECT_STATUS, (job_id,)).fetchone()
                if row is None:
                    raise KeyError(f"unknown job {job_id}")
                raise NotDeadError(f"job {job_id} is not dead (status is now {row[0]})")
        job = _job_from_row(row)
        _log_redrive(job.id, job.queue, job.task)
        return job

    def redrive_dead(
        self, queue: str | None = None, limit: int = 100, *, now: datetime | None = None
    ) -> int:
        """See `Backend.redrive_dead`. Committed before this returns.

        One statement, so all the jobs it picks are re-driven or none is. Each
        is logged at INFO, as `redrive` logs one.
        """
        require_storable_queue(queue)
        _require_limit(limit)
        now = _require_aware_now(now)
        with self._connect() as conn:
            params = {"queue": queue, "limit": limit, "now": now}
            rows = conn.execute(_REDRIVE_DEAD, params).fetchall()
        for job_id, job_queue, task in rows:
            _log_redrive(job_id, job_queue, task)
        return len(rows)

    def set_rate_limit(
        self, queue: str, limit: RateLimit | None, *, now: datetime | None = None
    ) -> None:
        """See `Backend.set_rate_limit`. Committed before this returns.

        Replacing a limit locks the queue's bucket row, so it waits for claims
        that are running on the queue and they wait for it; each sees the
        bucket either before the change or after it.
        """
        require_storable_queue(queue)
        now = _require_aware_now(now)
        with self._connect() as conn:
            if limit is None:
                conn.execute(_DELETE_LIMIT, (queue,))
            else:
                _store_limit(conn, queue, limit, now)
        logger.info(
            "set rate limit",
            extra={
                "queue": queue,
                "rate": None if limit is None else limit.rate,
                "burst": None if limit is None else limit.burst,
            },
        )

    def get_rate_limit(self, queue: str) -> RateLimit | None:
        """See `Backend.get_rate_limit`. Reads committed state."""
        require_storable_queue(queue)
        with self._connect() as conn:
            row = conn.execute(_SELECT_LIMIT, (queue,)).fetchone()
        return None if row is None else RateLimit(rate=row[0], burst=row[1])

    def stats(self, queue: str | None = None) -> dict[str, dict[JobStatus, int]]:
        """See `Backend.stats`. Reads committed state.

        The cost grows with the number of jobs in the table, finished ones
        included, also when `queue` is given (D029).
        """
        require_storable_queue(queue)
        with self._connect() as conn:
            rows = conn.execute(_STATS, {"queue": queue}).fetchall()
        return _stats_from_counts(rows)

    def oldest_due_age(self, queue: str, now: datetime | None = None) -> timedelta | None:
        """See `Backend.oldest_due_age`. Reads committed state.

        Takes no row locks and reads one entry of the claim index for each
        priority among the queue's queued jobs, so it is cheap for a queue that
        uses a handful of priorities and not for one that uses a different one
        for every job (D034).
        """
        require_storable_queue(queue)
        now = _require_aware_now(now)
        with self._connect() as conn:
            row = conn.execute(_OLDEST_DUE, {"queue": queue, "now": now}).fetchone()
        # An aggregate without GROUP BY always returns one row: NULL for no due job.
        assert row is not None
        return None if row[0] is None else _due_age(row[0], now)

    def ping(self) -> None:
        """See `Backend.ping`: connect, authenticate and run `SELECT 1`, or raise.

        Raises a `psycopg.Error` (`OperationalError` for a database that cannot be
        reached, refuses the login or does not answer in time). Uses a connection of
        its own, as every operation does (D007). Both stages are bounded by
        `ping_timeout`, on the client, so a server that has stopped answering cannot
        hold the caller: libpq's `connect_timeout` covers connecting and logging in
        (it never waits less than 2 s, and applies to each host address separately),
        and the query is sent without blocking and given up on after `ping_timeout`
        seconds. So a hung database holds the caller for at most about
        `max(2, ping_timeout) + ping_timeout` seconds for one host address (D050),
        not counting name resolution, which libpq does not bound (use `hostaddr`).
        Nothing is set on the server or in the caller's `options`; a `connect_timeout`
        inside `conninfo` is replaced by `ping_timeout`.
        """
        timeout = self._ping_timeout
        conn = psycopg.connect(self._conninfo, autocommit=True, connect_timeout=timeout)
        try:
            deadline = time.monotonic() + timeout
            pgconn = conn.pgconn
            pgconn.send_query(b"SELECT 1")
            # A selector, not `select.select`, which refuses a descriptor numbered 1024 or
            # more: a busy process would then report a healthy database as unavailable.
            with selectors.DefaultSelector() as selector:
                selector.register(pgconn.socket, selectors.EVENT_READ)
                while pgconn.is_busy():
                    remaining = deadline - time.monotonic()
                    if remaining <= 0 or not selector.select(remaining):
                        raise psycopg.OperationalError(
                            f"the database accepted the connection but did not answer "
                            f"SELECT 1 within {timeout} s"
                        )
                    pgconn.consume_input()
            result = pgconn.get_result()
            if result is None or result.status != pq.ExecStatus.TUPLES_OK:
                detail = b"" if result is None else result.error_message
                raise psycopg.OperationalError(
                    "SELECT 1 failed: " + detail.decode("utf-8", "replace").strip()
                )
        finally:
            # Not `with conn:`, whose exit would try a ROLLBACK on the connection that a
            # query is still running on, and wait for the answer that is not coming.
            conn.close()

    @staticmethod
    def _claim_lost_error(
        conn: psycopg.Connection[Any], job_id: uuid.UUID
    ) -> KeyError | ClaimLostError:
        """Explain why ack/fail matched no row: KeyError or ClaimLostError, as InMemoryBackend.

        This read happens after the update, so on a busy job the status shown
        may already have moved on (e.g. requeued and claimed again); the update
        itself was atomic either way.
        """
        row = conn.execute(_SELECT_STATUS, (job_id,)).fetchone()
        if row is None:
            return KeyError(f"unknown job {job_id}")
        return ClaimLostError(
            f"job {job_id} is not running under this claim (status is now {row[0]})"
        )

    def _connect(self) -> psycopg.Connection[Any]:
        # autocommit: every operation here is a single statement, so it needs
        # no explicit transaction, and the connection is never left idle in one.
        return psycopg.connect(self._conninfo, autocommit=True)


if TYPE_CHECKING:
    # Static check that PostgresBackend implements the Backend protocol: mypy
    # rejects this line if a method's signature drifts from backend.Backend.
    _protocol_check: type[Backend] = PostgresBackend


def _log_redrive(job_id: uuid.UUID, queue: str, task: str) -> None:
    """One record per re-driven job, the same from `redrive` and `redrive_dead`."""
    logger.info(
        "re-drove dead job",
        extra={"job_id": str(job_id), "queue": queue, "task": task, "attempt": 0},
    )


def _claim_limited(
    conn: psycopg.Connection[Any], params: dict[str, Any]
) -> tuple[dict[str, Any] | None, datetime | None]:
    """Claim from a rate-limited queue: a token and a job together, or neither (D026).

    Returns the job's row (or None) and, if the bucket refused, when it will next
    hold a token (D028).

    The bucket row is locked first and stays locked until the transaction ends,
    so concurrent claims on the queue spend tokens one at a time. The token is
    stored only if a job was claimed: with nothing due, or the bucket empty, the
    stored state stays as it was (`refill` computes the same bucket later, so an
    idle poll writes nothing).
    """
    queue, now = params["queue"], params["now"]
    with conn.transaction():
        bucket = conn.execute(_LOCK_BUCKET, (queue,)).fetchone()
        if bucket is None:
            # The limit was cleared since the caller looked: claim without one.
            return _run_claim(conn, params), None
        rate, burst, tokens, last = bucket
        limit = RateLimit(rate=rate, burst=burst)
        granted, left = try_take(refill(tokens, last, now, limit), limit)
        if not granted:
            # From the stored state, which is what the next claim will refill.
            due_at = token_due_at(tokens, last, limit)
            logger.debug(
                "queue is rate limited",
                extra={"queue": queue, "next_token_at": due_at.isoformat()},
            )
            return None, due_at
        row = _run_claim(conn, params)
        if row is not None:
            stored = {"queue": queue, "tokens": left, "last": advance(last, now)}
            conn.execute(_STORE_TOKENS, stored)
        return row, None


def _run_claim(conn: psycopg.Connection[Any], params: dict[str, Any]) -> dict[str, Any] | None:
    """Run the claim statement (D009) on `conn`; the job's row, or None."""
    with conn.cursor(row_factory=dict_row) as cur:
        return cur.execute(_CLAIM, params).fetchone()


def _store_limit(
    conn: psycopg.Connection[Any], queue: str, limit: RateLimit, now: datetime
) -> None:
    """Make `limit` the queue's limit: a full bucket if it had none, else `change_limit`.

    The loop goes round again only when another `set_rate_limit` created the row
    between our read and our insert; the next pass then finds and locks that row.
    Each extra pass needs another session to have won such a race, so it ends as
    soon as the creators stop; a row, once created, is replaced under its lock.
    """
    while True:
        with conn.transaction():
            params: dict[str, Any] = {
                "queue": queue,
                "rate": limit.rate,
                "burst": limit.burst,
                "now": now,
            }
            bucket = conn.execute(_LOCK_BUCKET, (queue,)).fetchone()
            if bucket is None:
                if conn.execute(_INSERT_LIMIT, params).fetchone() is not None:
                    return
                # Another set_rate_limit created the row after the read above:
                # go round again to lock it and settle against it.
                continue
            old = RateLimit(rate=bucket[0], burst=bucket[1])
            tokens, last = change_limit(bucket[2], bucket[3], now, old, limit)
            conn.execute(_REPLACE_LIMIT, {**params, "tokens": tokens, "last": last})
            return


def _insert_or_find(conn: psycopg.Connection[Any], job: Job) -> tuple[Job, bool]:
    """Store `job` on `conn`, or find the job that already has its key.

    Returns the job that now represents it and whether `job` itself was
    inserted. See _INSERT_UNLESS_TAKEN, _SELECT_BY_KEY and _INSERT for the
    three statements and when each one runs.
    """
    params = {
        "id": job.id,
        "queue": job.queue,
        "task": job.task,
        "payload": Jsonb(job.payload),
        "status": job.status.value,
        "attempts": job.attempts,
        "max_attempts": job.max_attempts,
        "last_error": job.last_error,
        "run_at": job.run_at,
        "created_at": job.created_at,
        "claim_id": job.claim_id,
        "locked_until": job.locked_until,
        "idempotency_key": job.idempotency_key,
        "priority": job.priority,
    }
    if conn.execute(_INSERT_UNLESS_TAKEN, params).fetchone() is not None:
        return job, True
    if job.idempotency_key is not None:
        with conn.cursor(row_factory=dict_row) as cur:
            row = cur.execute(_SELECT_BY_KEY, params).fetchone()
        if row is not None:
            return _job_from_row(row), False
    conn.execute(_INSERT, params)
    return job, True


def _job_from_row(row: dict[str, Any]) -> Job:
    # A row written before `Job` limited the queue name's length (D043) may hold a
    # longer one that still fits the indexes. Reading it back must not fail, so the
    # queue is set after construction, which skips its length check. This needs `Job`
    # to stay a plain mutable dataclass; the guard is
    # `test_a_queue_name_longer_than_job_allows_still_reads_back_and_runs`.
    job = Job(
        id=row["id"],
        task=row["task"],
        payload=row["payload"],
        status=JobStatus(row["status"]),
        attempts=row["attempts"],
        max_attempts=row["max_attempts"],
        last_error=row["last_error"],
        # psycopg returns timestamptz in the session's TimeZone; normalize to
        # UTC so jobs read back look like jobs created in Python (job._now).
        run_at=row["run_at"].astimezone(UTC),
        created_at=row["created_at"].astimezone(UTC),
        claim_id=row["claim_id"],
        locked_until=None if row["locked_until"] is None else row["locked_until"].astimezone(UTC),
        idempotency_key=row["idempotency_key"],
        priority=row["priority"],
    )
    job.queue = row["queue"]
    return job
