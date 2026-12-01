"""`job_to_dict`: the JSON form of a job shared by the CLI and, later, the HTTP API."""

from __future__ import annotations

import dataclasses
import json
import uuid
from datetime import UTC, datetime, timedelta, timezone

from taskq import Job, JobStatus
from taskq.job import job_to_dict


def test_every_field_is_present_and_the_dict_is_json_serializable() -> None:
    job = Job(task="t", payload={"n": [1, {"deep": None}], "s": "é"}, idempotency_key="k")
    data = job_to_dict(job)
    # Every Job field, so a field added to Job but not to job_to_dict fails here.
    assert set(data) == {f.name for f in dataclasses.fields(Job)}
    assert json.loads(json.dumps(data)) == data


def test_uuids_timestamps_and_status_are_strings() -> None:
    claim_id = uuid.uuid4()
    run_at = datetime(2026, 1, 2, 3, 4, 5, 678901, tzinfo=UTC)
    locked_until = datetime(2026, 1, 2, 3, 9, 5, tzinfo=timezone(timedelta(hours=2)))
    job = Job(
        task="t",
        status=JobStatus.RUNNING,
        run_at=run_at,
        claim_id=claim_id,
        locked_until=locked_until,
    )
    data = job_to_dict(job)
    assert data["id"] == str(job.id)
    assert data["status"] == "running"
    assert data["run_at"] == "2026-01-02T03:04:05.678901+00:00"
    assert data["locked_until"] == "2026-01-02T03:09:05+02:00"
    assert data["claim_id"] == str(claim_id)
    assert datetime.fromisoformat(data["created_at"]) == job.created_at


def test_priority_is_a_json_number() -> None:
    assert job_to_dict(Job(task="t"))["priority"] == 0
    assert job_to_dict(Job(task="t", priority=-3))["priority"] == -3


def test_absent_values_are_null() -> None:
    data = job_to_dict(Job(task="t"))
    assert data["claim_id"] is None
    assert data["locked_until"] is None
    assert data["last_error"] is None
    assert data["idempotency_key"] is None
