"""The Job model and its lifecycle.

A job moves through these states:

    QUEUED ──claim──▶ RUNNING ──ack──▶ SUCCEEDED
       ▲                 │
       └────retry────────┤ fail, or claim expired and reaped (attempts < max_attempts)
                         │
                         └──────────▶ DEAD (attempts exhausted)

While a job is RUNNING it carries the claim that took it: `claim_id`
identifies that claim (ack and fail must present it) and `locked_until` is
when it expires and the reaper may return the job to the queue (D013).

A job may carry an `idempotency_key`: enqueuing another job with the same key
in the same queue returns the job already stored instead of adding a second
one, for as long as that job exists (D014).

A job has an integer `priority` (default 0): within a queue, `claim` takes the
highest-priority due job first (D020).

`task`, `queue` and `idempotency_key` must be text that Postgres can store (no NUL,
no lone surrogate), so the in-memory backend does not accept jobs that only fail
once they reach Postgres (D014, D038). The backend methods that take a queue name
without a `Job` apply the same rule to it (`require_storable_queue`, D044). For the
same reason a `queue` has at most MAX_QUEUE_LENGTH characters and `max_attempts` at
most MAX_ATTEMPTS_LIMIT (D043).
These limits are checked when a `Job` is built, not on rows read back: a job read
from Postgres may carry a longer queue name stored under an older rule, so
`dataclasses.replace` on such a job raises (D043).
"""

from __future__ import annotations

import enum
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

# Longest idempotency key, in characters. Postgres keeps the key in a btree
# index, whose entries must stay under about 2.7 kB; 255 characters is at most
# 1020 bytes in UTF-8, so every key Job accepts fits the index (DECISIONS.md
# D014). The migration enforces the same limit.
MAX_IDEMPOTENCY_KEY_LENGTH = 255

# Longest queue name, in characters. Postgres keeps the queue in two btree indexes
# (claim, and idempotency key), whose entries must stay under about 2.7 kB: 255
# characters of queue and 255 of key are at most 2040 bytes in UTF-8 (D024, D043).
# The admin API's limit is this one.
MAX_QUEUE_LENGTH = 255

# The largest Postgres `integer`, the type of the `max_attempts` and `priority` columns.
_MAX_POSTGRES_INTEGER = 2**31 - 1

# Largest `Job.max_attempts` (D043).
MAX_ATTEMPTS_LIMIT = _MAX_POSTGRES_INTEGER

# The range of `Job.priority`: a Postgres `integer`, so every backend stores the
# same values (D020). The migration's column type enforces the same limits.
MIN_PRIORITY = -(2**31)
MAX_PRIORITY = _MAX_POSTGRES_INTEGER


class JobStatus(enum.StrEnum):
    QUEUED = "queued"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    DEAD = "dead"


def _now() -> datetime:
    return datetime.now(UTC)


def _require_aware_now(now: datetime | None) -> datetime:
    """Return `now`, or the current time if it is None; reject naive datetimes.

    Backends compare `now` with stored `run_at` values, which are always aware
    (D008). A naive `now` would raise TypeError in Python and be read in the
    session's TimeZone by Postgres, so the backends would disagree.
    """
    if now is None:
        return _now()
    return _require_aware(now, "now")


def _require_aware(value: datetime, name: str) -> datetime:
    """Return `value`; raise ValueError if it is naive (DECISIONS.md D008)."""
    if value.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware")
    return value


@dataclass
class Job:
    """A unit of work: a named task plus a JSON-serializable payload."""

    task: str
    payload: dict[str, Any] = field(default_factory=dict)
    queue: str = "default"
    max_attempts: int = 3
    id: uuid.UUID = field(default_factory=uuid.uuid4)
    status: JobStatus = JobStatus.QUEUED
    attempts: int = 0
    last_error: str | None = None
    run_at: datetime = field(default_factory=_now)
    created_at: datetime = field(default_factory=_now)
    # Set by claim, cleared when the job leaves RUNNING (DECISIONS.md D013).
    claim_id: uuid.UUID | None = None
    locked_until: datetime | None = None
    # At most one job per (queue, idempotency_key) exists (DECISIONS.md D014).
    idempotency_key: str | None = None
    # Higher runs first within a queue (DECISIONS.md D020).
    priority: int = 0

    def __post_init__(self) -> None:
        if not self.task:
            raise ValueError("task name must be non-empty")
        # Text every backend can store (D038); the module docstring says why.
        require_storable_text(self.task, "task")
        if len(self.queue) > MAX_QUEUE_LENGTH:  # before the scan below, which reads all of it
            raise ValueError(f"queue must be at most {MAX_QUEUE_LENGTH} characters long")
        require_storable_text(self.queue, "queue")
        if not 1 <= self.max_attempts <= MAX_ATTEMPTS_LIMIT:
            raise ValueError(f"max_attempts must be between 1 and {MAX_ATTEMPTS_LIMIT}")
        # A naive datetime has no single meaning: Postgres would read it in the
        # session's TimeZone, and claim() could not compare it with an aware `now`
        # (DECISIONS.md D008).
        for name in ("run_at", "created_at"):
            _require_aware(getattr(self, name), name)
        if self.locked_until is not None:
            _require_aware(self.locked_until, "locked_until")
        if self.idempotency_key is not None:
            _require_storable_key(self.idempotency_key)
        # bool is an int, but Postgres would refuse True for an integer column.
        if not isinstance(self.priority, int) or isinstance(self.priority, bool):
            raise ValueError("priority must be an integer")
        if not MIN_PRIORITY <= self.priority <= MAX_PRIORITY:
            raise ValueError(f"priority must be between {MIN_PRIORITY} and {MAX_PRIORITY}")


def _require_storable_key(key: str) -> None:
    """Raise ValueError unless every backend can store `key` (DECISIONS.md D014)."""
    if not 1 <= len(key) <= MAX_IDEMPOTENCY_KEY_LENGTH:
        raise ValueError(
            f"idempotency_key must be 1 to {MAX_IDEMPOTENCY_KEY_LENGTH} characters long"
        )
    require_storable_text(key, "idempotency_key")


def require_storable_text(text: str, name: str) -> None:
    """Raise ValueError, calling the value `name`, unless Postgres can hold `text`.

    Postgres `text` and `jsonb` cannot hold NUL, and psycopg cannot encode a
    lone surrogate as UTF-8; the in-memory backend would accept both, so the
    backends would disagree about which values work. This is the one rule for
    `Job`'s text fields, the backends' queue arguments and the admin API (D038, D044).
    """
    if "\x00" in text:
        raise ValueError(f"{name} must not contain NUL characters")
    try:
        text.encode("utf-8")
    except UnicodeEncodeError:
        raise ValueError(f"{name} must be valid Unicode text") from None


def require_storable_queue(queue: str | None) -> None:
    """Raise ValueError naming `queue` unless it is a queue name every backend can store.

    For the `Backend` methods that take a queue name without a `Job` (D044). None
    passes: the methods that filter by queue read it as "every queue". Only the
    character rule of `Job` applies, not its length limit, so a queue stored under
    an older rule can still be named here (D043). Like `require_storable_text`, an
    internal helper shared by the modules of this package, not re-exported from `taskq`.
    """
    if queue is not None:
        require_storable_text(queue, "queue")


def job_to_dict(job: Job) -> dict[str, Any]:
    """Return `job` as a dict that `json.dumps` accepts.

    UUIDs and timestamps become strings (the UUID's canonical form, and ISO 8601
    with the UTC offset); the status becomes its value. Every field is always
    present, `None` where a job has no value (DECISIONS.md D016). The command
    line prints this and the admin HTTP API returns it.
    """
    return {
        "id": str(job.id),
        "task": job.task,
        "queue": job.queue,
        "status": job.status.value,
        "payload": job.payload,
        "max_attempts": job.max_attempts,
        "attempts": job.attempts,
        "last_error": job.last_error,
        "run_at": job.run_at.isoformat(),
        "created_at": job.created_at.isoformat(),
        "claim_id": None if job.claim_id is None else str(job.claim_id),
        "locked_until": None if job.locked_until is None else job.locked_until.isoformat(),
        "idempotency_key": job.idempotency_key,
        "priority": job.priority,
    }
