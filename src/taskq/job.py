"""The Job model and its lifecycle.

A job moves through these states:

    QUEUED ──claim──▶ RUNNING ──ack──▶ SUCCEEDED
       ▲                 │
       └────retry────────┤ (attempts < max_attempts)
                         │
                         └──────────▶ DEAD (attempts exhausted)
"""

from __future__ import annotations

import enum
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any


class JobStatus(enum.StrEnum):
    QUEUED = "queued"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    DEAD = "dead"


def _now() -> datetime:
    return datetime.now(UTC)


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

    def __post_init__(self) -> None:
        if not self.task:
            raise ValueError("task name must be non-empty")
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be >= 1")
        # A naive datetime has no single meaning: Postgres would read it in the
        # session's TimeZone, and claim() could not compare it with an aware `now`
        # (DECISIONS.md D008).
        for name in ("run_at", "created_at"):
            if getattr(self, name).utcoffset() is None:
                raise ValueError(f"{name} must be timezone-aware")
