"""Postgres storage backend.

Jobs live in the `taskq_jobs` table created by `taskq.migrate` (DECISIONS.md
D006). Run the migrations before using the backend; it does not create tables
itself.

Each operation opens its own short-lived connection from `conninfo`, so one
`PostgresBackend` can be shared by many threads (see DECISIONS.md D007).
`enqueue` can instead run on a connection the caller passes in, so the job is
inserted in the caller's transaction and commits or rolls back with their
own writes (D001).

`claim` takes the oldest due job in one statement, locking it with `FOR
UPDATE SKIP LOCKED` so concurrent workers each get a different job without
waiting on each other (D009). `ack` and `fail` finish a claimed job with one
conditional `UPDATE … WHERE status = 'running'`, so of two concurrent calls
on the same job exactly one wins (D010).
"""

from __future__ import annotations

import logging
import uuid
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from taskq.job import Job, JobStatus, _require_aware, _require_aware_now

if TYPE_CHECKING:
    from taskq.backend import Backend

logger = logging.getLogger(__name__)

# The columns that make up a Job, in one place: _INSERT writes them, every
# statement that reads a job back (SELECT, RETURNING) uses this list, and
# _job_from_row reads it.
_JOB_COLUMNS = (
    "id, queue, task, payload, status, attempts, max_attempts, last_error, run_at, created_at"
)

_INSERT = f"""
    INSERT INTO taskq_jobs ({_JOB_COLUMNS})
    VALUES
        (%(id)s, %(queue)s, %(task)s, %(payload)s, %(status)s, %(attempts)s,
         %(max_attempts)s, %(last_error)s, %(run_at)s, %(created_at)s)
"""

_SELECT_BY_ID = f"""
    SELECT {_JOB_COLUMNS}
    FROM taskq_jobs
    WHERE id = %s
"""


# One statement, so the claim is atomic without an explicit transaction
# (DECISIONS.md D009):
# - The subquery finds the oldest due queued job through taskq_jobs_claim_idx
#   (its WHERE and ORDER BY match the partial index, D006) and locks it.
#   SKIP LOCKED makes it pass over rows other claims have locked instead of
#   waiting for them, so concurrent claims each take a different job.
# - `id = (subquery)` makes the subquery a scalar InitPlan that runs exactly
#   once. `id IN (subquery)` could be planned as a join that re-runs the
#   LIMIT 1 subquery and locks (and claims) more than one row.
# - Under READ COMMITTED, FOR UPDATE re-checks the WHERE clause against the
#   newest version of a row it locks, so a job another worker claimed and
#   committed since our snapshot no longer matches `status = 'queued'`.
_CLAIM = f"""
    UPDATE taskq_jobs
    SET status = 'running', attempts = attempts + 1, updated_at = now()
    WHERE id = (
        SELECT id
        FROM taskq_jobs
        WHERE queue = %(queue)s AND status = 'queued' AND run_at <= %(now)s
        ORDER BY run_at, created_at
        LIMIT 1
        FOR UPDATE SKIP LOCKED
    )
    RETURNING {_JOB_COLUMNS}
"""


# ack and fail are compare-and-set updates (DECISIONS.md D010): the
# `status = 'running'` condition and the write happen in one statement, so a
# job can only be finished once. Under READ COMMITTED, an UPDATE that finds the
# row locked by a concurrent ack/fail waits for it, then re-checks the WHERE
# clause against the committed result; the loser matches no row instead of
# overwriting the winner. When no row matches, the caller reads the job back
# only to explain why (unknown id or wrong status).
# ack returns None, so _ACK returns only the columns its log line needs.
_ACK = """
    UPDATE taskq_jobs
    SET status = 'succeeded', updated_at = now()
    WHERE id = %(id)s AND status = 'running'
    RETURNING queue, task, attempts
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
        updated_at = now()
    WHERE id = %(id)s AND status = 'running'
    RETURNING {_JOB_COLUMNS}
"""

_SELECT_STATUS = """
    SELECT status
    FROM taskq_jobs
    WHERE id = %s
"""


class PostgresBackend:
    """Backend that stores jobs in Postgres.

    `conninfo` is a libpq connection string or URL, e.g.
    `postgresql://user:pass@localhost:5432/app`.
    """

    def __init__(self, conninfo: str) -> None:
        self._conninfo = conninfo

    def enqueue(self, job: Job, *, conn: psycopg.Connection[Any] | None = None) -> Job:
        """Insert `job` and return it.

        Without `conn`, the insert is committed before this returns. With
        `conn`, it runs on that connection and is neither committed nor rolled
        back here: the job becomes visible to workers only when the caller
        commits, and disappears if the caller rolls back. (If `conn` is in
        autocommit mode and not inside `conn.transaction()`, there is no
        caller transaction and the insert commits immediately.)

        Raises `psycopg.errors.UniqueViolation` if a job with the same id
        exists. On a caller's `conn`, that error aborts the caller's whole
        transaction, as any failed statement does in Postgres; wrap the call in
        `conn.transaction()` (a savepoint) to recover from it and continue.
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
        }
        if conn is None:
            with self._connect() as own:
                own.execute(_INSERT, params)
        else:
            conn.execute(_INSERT, params)
        # With a caller's connection this is logged before their commit, so the
        # job may still be rolled back.
        logger.debug(
            "enqueued job",
            extra={
                "job_id": str(job.id),
                "queue": job.queue,
                "task": job.task,
                "in_caller_transaction": conn is not None,
            },
        )
        return job

    def get(self, job_id: uuid.UUID) -> Job | None:
        """Return the committed state of the job, or None if there is no such job."""
        with self._connect() as conn, conn.cursor(row_factory=dict_row) as cur:
            row = cur.execute(_SELECT_BY_ID, (job_id,)).fetchone()
        return None if row is None else _job_from_row(row)

    def claim(self, queue: str = "default", now: datetime | None = None) -> Job | None:
        """See `Backend.claim`. Postgres specifics (DECISIONS.md D009):

        - The claim is committed before this returns, and any number of
          threads or processes can claim from one queue at once without ever
          getting the same job.
        - Due jobs that another session holds a row lock on are skipped, not
          waited for, so None means "nothing claimable right now", not
          necessarily "queue empty".
        - `now` defaults to this process's clock, not the database's.
        """
        now = _require_aware_now(now)
        with self._connect() as conn, conn.cursor(row_factory=dict_row) as cur:
            row = cur.execute(_CLAIM, {"queue": queue, "now": now}).fetchone()
        if row is None:
            return None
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
        return job

    def ack(self, job_id: uuid.UUID) -> None:
        """See `Backend.ack`. Committed before this returns."""
        with self._connect() as conn:
            row = conn.execute(_ACK, {"id": job_id}).fetchone()
            if row is None:
                raise self._not_running_error(conn, job_id)
        queue, task, attempts = row
        logger.debug(
            "acked job",
            extra={"job_id": str(job_id), "queue": queue, "task": task, "attempt": attempts},
        )

    def fail(self, job_id: uuid.UUID, error: str, *, retry_at: datetime | None = None) -> Job:
        """See `Backend.fail`. Committed before this returns.

        `retry_at` is compared with `claim`'s `now`, so like `now` it is on
        the workers' clock, not the database's (D009).
        """
        if retry_at is not None:
            _require_aware(retry_at, "retry_at")
        params = {"id": job_id, "error": error, "retry_at": retry_at}
        with self._connect() as conn:
            with conn.cursor(row_factory=dict_row) as cur:
                row = cur.execute(_FAIL, params).fetchone()
            if row is None:
                raise self._not_running_error(conn, job_id)
        job = _job_from_row(row)
        extra = {
            "job_id": str(job.id),
            "queue": job.queue,
            "task": job.task,
            "attempt": job.attempts,
            "status": job.status.value,
        }
        if job.status is JobStatus.QUEUED:
            # When the retry is due. A DEAD job's run_at is its old schedule,
            # which would read like a retry time, so it is not logged.
            extra["retry_at"] = job.run_at.isoformat()
        logger.debug("failed job", extra=extra)
        return job

    @staticmethod
    def _not_running_error(
        conn: psycopg.Connection[Any], job_id: uuid.UUID
    ) -> KeyError | ValueError:
        """Explain why ack/fail matched no row: KeyError or ValueError, as InMemoryBackend.

        This read happens after the update, so on a busy job the status shown
        may already have moved on (e.g. requeued and claimed again); the update
        itself was atomic either way.
        """
        row = conn.execute(_SELECT_STATUS, (job_id,)).fetchone()
        if row is None:
            return KeyError(f"unknown job {job_id}")
        return ValueError(f"job {job_id} was not running when finished (status is now {row[0]})")

    def _connect(self) -> psycopg.Connection[Any]:
        # autocommit: every operation here is a single statement, so it needs
        # no explicit transaction, and the connection is never left idle in one.
        return psycopg.connect(self._conninfo, autocommit=True)


if TYPE_CHECKING:
    # Static check that PostgresBackend implements the Backend protocol: mypy
    # rejects this line if a method's signature drifts from backend.Backend.
    _protocol_check: type[Backend] = PostgresBackend


def _job_from_row(row: dict[str, Any]) -> Job:
    return Job(
        id=row["id"],
        queue=row["queue"],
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
    )
