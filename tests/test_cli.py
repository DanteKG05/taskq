"""The `python -m taskq` command line, driven through `main(argv)`.

Argument and environment errors need no database. The rest run against the
Postgres test schema, which `DATABASE_URL` points at for the duration of a test.
"""

from __future__ import annotations

import contextlib
import io
import json
import logging
import os
import runpy
import signal
import socket
import sys
import threading
import uuid
from collections.abc import Iterator, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

import psycopg
import pytest
import worker_app
from http_utils import request
from pg_env import fresh_schema
from thread_utils import join_taskq_threads

from taskq import (
    AttemptResult,
    InMemoryBackend,
    Job,
    JobStatus,
    PostgresBackend,
    RateLimit,
    WorkerPool,
    cli,
)
from taskq.cli import main
from taskq.job import MAX_PRIORITY, MIN_PRIORITY, job_to_dict
from taskq.metrics_server import MetricsServer
from taskq.prometheus import CONTENT_TYPE
from taskq.ratelimit import MAX_BURST

# Rates and bursts argparse refuses; a burst of 2**31 it accepts and `RateLimit` refuses (below).
RATES_REFUSED = ["0", "0.0", "-1", "nan", "inf", "-inf", "1e999", "1e-999", "abc", "", "1_0", " 5",
                 "5 ", "\uff15", "1,5", "0x10", "+5"]  # fmt: skip
BURSTS_REFUSED = [
    *["0", "-1", "1.5", "many", "", "1_0", " 5", "\uff15", "1e2"],
    str(2**63),
    "9" * 5000,
]
# Priorities argparse refuses: not plain decimal integers, or outside Job's 32-bit range.
PRIORITIES_REFUSED = [
    *["many", "", "1.5", "1e2", "1_0", " 5", "5 ", "5\n", "\uff15", "+5", "0x10", "-"],
    str(MAX_PRIORITY + 1),
    str(MIN_PRIORITY - 1),
    "9" * 5000,
    "-" + "9" * 5000,
]


@pytest.fixture
def no_database_url(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DATABASE_URL", raising=False)


@pytest.fixture
def cli_db(
    postgres_backend: PostgresBackend, jobs_conninfo: str, monkeypatch: pytest.MonkeyPatch
) -> PostgresBackend:
    """The migrated, emptied test schema, as the CLI's `DATABASE_URL`."""
    monkeypatch.setenv("DATABASE_URL", jobs_conninfo)
    return postgres_backend


def run(capsys: pytest.CaptureFixture[str], *argv: str) -> tuple[int, str, str]:
    code = main(list(argv))
    captured = capsys.readouterr()
    return code, captured.out, captured.err


def run_json(capsys: pytest.CaptureFixture[str], *argv: str) -> dict[str, Any]:
    code, out, _ = run(capsys, *argv)
    assert code == 0
    data = json.loads(out)
    assert isinstance(data, dict)
    return data


# --- argument and environment errors: no database needed ---


@pytest.mark.parametrize(
    "argv",
    [
        [],
        ["frobnicate"],
        ["enqueue"],
        ["enqueue", "t", "--max-attempts", "many"],
        ["enqueue", "t", "--no-such-option"],
        ["enqueue", "t", "--priority"],
        *(["enqueue", "t", "--priority", priority] for priority in PRIORITIES_REFUSED),
        ["get"],
        ["get", "not-a-uuid"],
        ["get", str(uuid.uuid4()), "extra"],
        ["dead", "extra"],
        ["dead", "--limit"],
        ["dead", "--limit", "many"],
        ["dead", "--limit", "1.5"],
        ["dead", "--limit", "1_000"],
        ["dead", "--limit", "\uff15"],  # a full-width digit
        ["dead", "--limit", "0"],
        ["dead", "--limit", "-1"],
        ["dead", "--limit", str(2**63)],  # more than Postgres accepts as a LIMIT
        ["dead", "--limit", "9" * 5000],  # more digits than int() converts
        ["redrive"],
        ["redrive", "not-a-uuid"],
        ["redrive", str(uuid.uuid4()), "extra"],
        ["redrive-dead", "extra"],
        ["redrive-dead", "--limit"],
        ["redrive-dead", "--limit", "many"],
        ["redrive-dead", "--limit", "1.5"],
        ["redrive-dead", "--limit", "1_000"],
        ["redrive-dead", "--limit", "\uff15"],  # a full-width digit
        ["redrive-dead", "--limit", "0"],
        ["redrive-dead", "--limit", "-1"],
        ["redrive-dead", "--limit", str(2**63)],  # more than Postgres accepts as a LIMIT
        ["redrive-dead", "--queue"],
        ["stats", "extra"],
        ["stats", "--queue"],
        ["stats", "--by-queue", "extra"],
        ["stats", "--by-queue=yes"],
        ["stats", "--by-queue", "--queue", "mail"],
        ["stats", "--queue", "mail", "--by-queue"],
        ["stats", "--by-queue", "--queue", ""],
        ["rate-limit"],
        ["rate-limit", "frobnicate"],
        ["rate-limit", "set"],
        ["rate-limit", "set", "q"],
        ["rate-limit", "set", "q", "--rate", "5"],
        ["rate-limit", "set", "q", "--burst", "5"],
        ["rate-limit", "set", "q", "--rate", "5", "--burst", "5", "extra"],
        *(["rate-limit", "set", "q", "--rate", rate, "--burst", "5"] for rate in RATES_REFUSED),
        *(["rate-limit", "set", "q", "--rate", "5", "--burst", burst] for burst in BURSTS_REFUSED),
        ["rate-limit", "show"],
        ["rate-limit", "show", "q", "extra"],
        ["rate-limit", "clear"],
        ["rate-limit", "clear", "q", "--rate", "5"],
    ],
)
def test_bad_arguments_exit_2(argv: list[str], capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as excinfo:
        main(argv)
    assert excinfo.value.code == 2
    assert "usage:" in capsys.readouterr().err


@pytest.mark.parametrize("priority", [MAX_PRIORITY + 1, MIN_PRIORITY - 1])
def test_a_priority_out_of_range_names_the_range(
    priority: int, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as excinfo:
        main(["enqueue", "t", "--priority", str(priority)])
    assert excinfo.value.code == 2
    err = capsys.readouterr().err
    assert f"must be between {MIN_PRIORITY} and {MAX_PRIORITY}" in err
    assert "--priority" in err


@pytest.mark.parametrize(
    ("payload", "message"),
    [
        ("{not json", "not valid JSON"),
        ("", "not valid JSON"),
        ("[1, 2]", "must be a JSON object, not list"),
        ('"text"', "must be a JSON object, not str"),
        ("null", "must be a JSON object, not NoneType"),
        ('{"x": NaN}', "NaN is not allowed"),
        ('{"x": Infinity}', "Infinity is not allowed"),
        ('{"x": 1e999}', "out of range"),
        ('{"x": -1e999}', "out of range"),
        ("[" * 100_000, "not valid JSON"),
    ],
)
def test_an_invalid_payload_exits_2(
    payload: str, message: str, no_database_url: None, capsys: pytest.CaptureFixture[str]
) -> None:
    code, out, err = run(capsys, "enqueue", "t", "--payload", payload)
    assert (code, out) == (2, "")
    assert err.startswith("error: --payload")
    assert message in err


@pytest.mark.parametrize(
    "argv",
    [
        ["enqueue", ""],
        ["enqueue", "t", "--max-attempts", "0"],
        ["enqueue", "t", "--max-attempts", str(2**31)],
        ["enqueue", "t", "--queue", "q" * 256],
        ["enqueue", "t", "--idempotency-key", ""],
        ["enqueue", "t", "--idempotency-key", "a\x00b"],
        ["enqueue", "t", "--idempotency-key", "k" * 256],
    ],
)
def test_values_a_job_rejects_exit_2(
    argv: list[str], no_database_url: None, capsys: pytest.CaptureFixture[str]
) -> None:
    code, out, err = run(capsys, *argv)
    assert (code, out) == (2, "")
    assert err.startswith("error: ")


@pytest.mark.parametrize(
    ("argv", "message"),
    [
        (["enqueue", "a\x00b"], "task must not contain NUL characters"),
        (["enqueue", "t", "--queue", "a\x00b"], "queue must not contain NUL characters"),
        # What Python makes of undecodable command-line bytes.
        (["enqueue", "report-\udcff"], "task must be valid Unicode text"),
        (["enqueue", "t", "--queue", "\udcff"], "queue must be valid Unicode text"),
        (["enqueue", "t", "--idempotency-key", "\udcff"], "idempotency_key must be valid"),
    ],
)
def test_enqueue_names_the_text_field_job_refuses(
    argv: list[str], message: str, no_database_url: None, capsys: pytest.CaptureFixture[str]
) -> None:
    """`Job` refuses these (D038), before the database is looked at: no DATABASE_URL is set,
    and the refusal still comes first. Without the check in `Job` the error would be
    "DATABASE_URL is not set", or, with a database, the generic Unicode message of `main`."""
    code, out, err = run(capsys, *argv)
    assert (code, out) == (2, "")
    assert err.startswith(f"error: {message}")
    assert err.count("\n") == 1


@pytest.mark.parametrize(
    "argv",
    [
        ["enqueue", "t"],
        ["get", str(uuid.uuid4())],
        ["dead"],
        ["redrive", str(uuid.uuid4())],
        ["redrive-dead"],
        ["stats"],
        ["stats", "--by-queue"],
        ["rate-limit", "set", "q", "--rate", "5", "--burst", "5"],
        ["rate-limit", "show", "q"],
        ["rate-limit", "clear", "q"],
    ],
)
@pytest.mark.parametrize("value", [None, "", "  "])
def test_a_missing_database_url_exits_2(
    argv: list[str],
    value: str | None,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    if value is None:
        monkeypatch.delenv("DATABASE_URL", raising=False)
    else:
        monkeypatch.setenv("DATABASE_URL", value)
    code, out, err = run(capsys, *argv)
    assert (code, out) == (2, "")
    assert err == "error: DATABASE_URL is not set\n"


@pytest.mark.parametrize(
    "template",
    [
        ["dead", "--queue", "{}"],
        ["redrive-dead", "--queue", "{}"],
        ["stats", "--queue", "{}"],
        ["rate-limit", "set", "{}", "--rate", "5", "--burst", "5"],
        ["rate-limit", "show", "{}"],
        ["rate-limit", "clear", "{}"],
    ],
    ids=["dead", "redrive-dead", "stats", "rate-limit-set", "rate-limit-show", "rate-limit-clear"],
)
@pytest.mark.parametrize(
    ("queue", "message"),
    [
        ("\udcff", "queue must be valid Unicode text"),  # how Python decodes undecodable bytes
        ("a\x00b", "queue must not contain NUL characters"),
    ],
    ids=["lone-surrogate", "nul"],
)
def test_a_queue_name_postgres_cannot_store_exits_2(
    template: list[str],
    queue: str,
    message: str,
    no_database_url: None,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The backends refuse these (D044); the command says so as a usage error, one line,
    before the database is looked at: no DATABASE_URL is set, and this still comes first."""
    code, out, err = run(capsys, *(arg.format(queue) if arg == "{}" else arg for arg in template))
    assert (code, out) == (2, "")
    assert err == f"error: {message}\n"


def test_a_lone_surrogate_in_database_url_exits_2(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    # Python decodes undecodable environment bytes this way, and psycopg cannot encode
    # the result when it connects.
    monkeypatch.setenv("DATABASE_URL", "host=\udcff dbname=x")
    code, out, err = run(capsys, "stats")
    assert (code, out) == (2, "")
    assert err == "error: DATABASE_URL must be valid Unicode text\n"


@pytest.mark.parametrize(
    "argv",
    [
        ["get", str(uuid.uuid4())],
        ["dead"],
        ["redrive", str(uuid.uuid4())],
        ["redrive-dead"],
        ["stats"],
        ["stats", "--by-queue"],
        ["rate-limit", "set", "q", "--rate", "5", "--burst", "5"],
        ["rate-limit", "show", "q"],
        ["rate-limit", "clear", "q"],
    ],
)
def test_an_unreachable_database_exits_1(
    argv: list[str], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("DATABASE_URL", "postgresql://localhost:1/none?connect_timeout=2")
    code, out, err = run(capsys, *argv)
    assert (code, out) == (1, "")
    assert err.startswith("error: database error: ")
    assert err.count("\n") == 1


# --- against Postgres ---


def test_enqueue_prints_the_stored_job(
    cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    data = run_json(
        capsys,
        "enqueue",
        "send_email",
        "--queue",
        "mail",
        "--payload",
        '{"to": "a@example.com", "tags": [1, null]}',
        "--max-attempts",
        "5",
        "--idempotency-key",
        "welcome:7",
    )
    stored = cli_db.get(uuid.UUID(data["id"]))
    assert stored is not None
    assert data == job_to_dict(stored)
    assert (stored.task, stored.queue, stored.max_attempts) == ("send_email", "mail", 5)
    assert stored.payload == {"to": "a@example.com", "tags": [1, None]}
    assert stored.idempotency_key == "welcome:7"
    assert data["status"] == "queued"


def test_enqueue_defaults(cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]) -> None:
    data = run_json(capsys, "enqueue", "t")
    assert (data["queue"], data["payload"], data["max_attempts"]) == ("default", {}, 3)
    assert data["idempotency_key"] is None
    assert data["priority"] == 0
    assert cli_db.claim("default") is not None  # a worker can take it


@pytest.mark.parametrize("priority", [10, -5, 0, MIN_PRIORITY, MAX_PRIORITY])
def test_enqueue_priority_is_stored_and_printed(
    priority: int, cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    data = run_json(capsys, "enqueue", "t", "--priority", str(priority))
    assert data["priority"] == priority
    stored = cli_db.get(uuid.UUID(data["id"]))
    assert stored is not None
    assert stored.priority == priority
    assert data == job_to_dict(stored)


def test_a_reused_idempotency_key_returns_the_stored_priority(
    cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    first = run_json(capsys, "enqueue", "t", "--idempotency-key", "k", "--priority", "5")
    code, out, _ = run(capsys, "enqueue", "t", "--idempotency-key", "k", "--priority", "9")
    again = json.loads(out)
    assert code == 0
    assert (again["id"], again["priority"]) == (first["id"], 5)


def test_a_job_enqueued_with_a_priority_is_claimed_before_older_jobs(
    cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    run_json(capsys, "enqueue", "plain")
    run_json(capsys, "enqueue", "low", "--priority", "-3")
    urgent = run_json(capsys, "enqueue", "urgent", "--priority", "10")
    claimed = [cli_db.claim("default") for _ in range(3)]
    assert [job.task for job in claimed if job is not None] == ["urgent", "plain", "low"]
    assert claimed[0] is not None
    assert str(claimed[0].id) == urgent["id"]


def test_the_stored_job_is_one_a_worker_can_claim_and_the_cli_can_see(
    cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    created = run_json(capsys, "enqueue", "t")
    claimed = cli_db.claim("default")
    assert claimed is not None
    seen = run_json(capsys, "get", created["id"])
    assert seen["status"] == "running"
    assert seen["attempts"] == 1
    assert seen["claim_id"] == str(claimed.claim_id)
    assert seen["locked_until"] is not None


def test_enqueue_then_get_round_trips(
    cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    created = run_json(capsys, "enqueue", "t", "--payload", '{"é": "日本", "n": 1.5}')
    assert run_json(capsys, "get", created["id"]) == created


def test_a_reused_key_prints_the_existing_job_and_says_so_on_stderr(
    cli_db: PostgresBackend, jobs_conninfo: str, capsys: pytest.CaptureFixture[str]
) -> None:
    code, out, err = run(capsys, "enqueue", "first", "--idempotency-key", "k")
    assert (code, err) == (0, "")
    first = json.loads(out)

    code, out, err = run(
        capsys, "enqueue", "second", "--payload", '{"x": 1}', "--idempotency-key", "k"
    )
    assert code == 0
    assert json.loads(out) == first  # the job already stored, unchanged
    assert err == (
        f"idempotency key 'k' is already used in queue 'default'; "
        f"returning the existing job {first['id']}\n"
    )
    with psycopg.connect(jobs_conninfo) as conn:
        assert conn.execute("SELECT count(*) FROM taskq_jobs").fetchone() == (1,)


def test_the_same_key_in_another_queue_is_a_new_job(
    cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    first = run_json(capsys, "enqueue", "t", "--idempotency-key", "k")
    code, out, err = run(capsys, "enqueue", "t", "--queue", "other", "--idempotency-key", "k")
    assert (code, err) == (0, "")
    assert json.loads(out)["id"] != first["id"]


def test_get_reports_a_missing_job_with_exit_1(
    cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    missing = uuid.uuid4()
    code, out, err = run(capsys, "get", str(missing))
    assert (code, out) == (1, "")
    assert err == f"error: no job {missing}\n"


@pytest.mark.parametrize(
    "payload", ['{"a": "\\u0000"}', '{"a": "\\ud800"}'], ids=["NUL", "lone-surrogate"]
)
def test_a_payload_postgres_cannot_store_exits_1_and_stores_nothing(
    payload: str, cli_db: PostgresBackend, jobs_conninfo: str, capsys: pytest.CaptureFixture[str]
) -> None:
    # TODO(#20): remove with the CLI's handler once Job validates payloads up front.
    code, out, err = run(capsys, "enqueue", "t", "--payload", payload)
    assert (code, out) == (1, "")
    assert err.startswith("error: database error: ")
    assert err.count("\n") == 1
    with psycopg.connect(jobs_conninfo) as conn:
        assert conn.execute("SELECT count(*) FROM taskq_jobs").fetchone() == (0,)


@pytest.mark.parametrize(
    "argv",
    [
        ["enqueue", "t"],
        ["get", str(uuid.uuid4())],
        ["dead"],
        ["redrive", str(uuid.uuid4())],
        ["redrive-dead"],
        ["stats"],
        ["stats", "--by-queue"],
        ["rate-limit", "set", "q", "--rate", "5", "--burst", "5"],
        ["rate-limit", "show", "q"],
        ["rate-limit", "clear", "q"],
    ],
    ids=[
        "enqueue",
        "get",
        "dead",
        "redrive",
        "redrive-dead",
        "stats",
        "stats-by-queue",
        "rate-limit-set",
        "rate-limit-show",
        "rate-limit-clear",
    ],
)
def test_an_unmigrated_database_says_to_run_the_migrations(
    argv: list[str],
    database_url: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    with fresh_schema(database_url) as conninfo:
        monkeypatch.setenv("DATABASE_URL", conninfo)
        code, out, err = run(capsys, *argv)
        assert (code, out) == (1, "")
        assert "python -m taskq.migrate" in err


# --- dead letters: `dead`, `redrive` and `redrive-dead` (D015, D019, D042) ---


def kill(backend: PostgresBackend, task: str, *, queue: str = "default") -> Job:
    """Enqueue a one-attempt job and fail it, so that it ends DEAD with last_error "boom"."""
    backend.enqueue(Job(task=task, queue=queue, max_attempts=1))
    claimed = backend.claim(queue)
    assert claimed is not None and claimed.task == task
    backend.fail(claimed, "boom")
    dead = backend.get(claimed.id)
    assert dead is not None and dead.status is JobStatus.DEAD
    return dead


def run_json_list(capsys: pytest.CaptureFixture[str], *argv: str) -> list[dict[str, Any]]:
    code, out, err = run(capsys, *argv)
    assert (code, err) == (0, "")
    data = json.loads(out)
    assert isinstance(data, list)
    return data


def test_dead_with_no_dead_jobs_prints_an_empty_array(
    cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    cli_db.enqueue(Job(task="still-queued"))
    assert run_json_list(capsys, "dead") == []


def test_dead_lists_dead_jobs_newest_first_in_the_job_json_shape(
    cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    first = kill(cli_db, "first")
    second = kill(cli_db, "second", queue="mail")
    cli_db.enqueue(Job(task="queued"))  # not dead: not listed
    assert run_json_list(capsys, "dead") == [job_to_dict(second), job_to_dict(first)]


def test_dead_filters_by_queue_and_applies_the_limit(
    cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    kill(cli_db, "a")
    mail = [kill(cli_db, "m1", queue="mail"), kill(cli_db, "m2", queue="mail")]
    kill(cli_db, "b")
    assert [j["task"] for j in run_json_list(capsys, "dead", "--queue", "mail")] == ["m2", "m1"]
    assert [j["task"] for j in run_json_list(capsys, "dead", "--limit", "3")] == ["b", "m2", "m1"]
    assert [j["id"] for j in run_json_list(capsys, "dead", "--queue", "mail", "--limit", "1")] == [
        str(mail[1].id)
    ]
    assert run_json_list(capsys, "dead", "--queue", "nothing-here") == []


def test_dead_limits_to_100_by_default(
    cli_db: PostgresBackend, jobs_conninfo: str, capsys: pytest.CaptureFixture[str]
) -> None:
    # Raw SQL: 101 jobs killed through claim and fail would be slow for one boundary check.
    with psycopg.connect(jobs_conninfo) as conn:
        conn.execute(
            "INSERT INTO taskq_jobs (id, queue, task, payload, status, attempts, max_attempts,"
            " run_at) SELECT gen_random_uuid(), 'default', 't', '{}', 'dead', 1, 1, now()"
            " FROM generate_series(1, 101)"
        )
    assert len(run_json_list(capsys, "dead")) == 100
    assert len(run_json_list(capsys, "dead", "--limit", "101")) == 101


def test_redrive_requeues_a_dead_job_and_a_worker_can_claim_it(
    cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    dead = kill(cli_db, "flaky")
    assert dead.attempts == 1
    data = run_json(capsys, "redrive", str(dead.id))
    assert (data["id"], data["status"], data["attempts"]) == (str(dead.id), "queued", 0)
    assert data["last_error"] == "boom"  # kept as history (D015)
    stored = cli_db.get(dead.id)
    assert stored is not None
    assert data == job_to_dict(stored)
    assert run_json_list(capsys, "dead") == []
    claimed = cli_db.claim("default")
    assert claimed is not None and claimed.id == dead.id
    assert claimed.attempts == 1


def test_redrive_reports_an_unknown_job_with_exit_1(
    cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    missing = uuid.uuid4()
    code, out, err = run(capsys, "redrive", str(missing))
    assert (code, out) == (1, "")
    assert err == f"error: no job {missing}\n"


def test_redrive_says_when_the_job_is_not_dead(
    cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    running = cli_db.enqueue(Job(task="first"))
    queued = cli_db.enqueue(Job(task="second"))
    claimed = cli_db.claim("default")  # the oldest due job: `first`
    assert claimed is not None and claimed.id == running.id
    for job, status in ((running, "running"), (queued, "queued")):
        code, out, err = run(capsys, "redrive", str(job.id))
        assert (code, out) == (1, "")
        assert err == f"error: job {job.id} is not dead (status is now {status})\n"
        assert "no job" not in err  # not the message for an unknown id


def test_redriving_a_job_twice_fails_the_second_time(
    cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    dead = kill(cli_db, "once")
    run_json(capsys, "redrive", str(dead.id))
    code, out, err = run(capsys, "redrive", str(dead.id))
    assert (code, out) == (1, "")
    assert "is not dead" in err and "no job" not in err


def test_redrive_dead_requeues_every_dead_job_and_prints_the_count(
    cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    first = kill(cli_db, "first")
    second = kill(cli_db, "second", queue="mail")
    queued = cli_db.enqueue(Job(task="queued"))  # not dead: left alone
    code, out, err = run(capsys, "redrive-dead")
    assert (code, err) == (0, "")
    assert json.loads(out) == {"redriven": 2}
    for job in (first, second):
        stored = cli_db.get(job.id)
        assert stored is not None
        assert (stored.status, stored.attempts, stored.last_error) == (JobStatus.QUEUED, 0, "boom")
    assert cli_db.get(queued.id) == queued
    assert run_json_list(capsys, "dead") == []
    claimed = cli_db.claim("mail")
    assert claimed is not None and claimed.id == second.id and claimed.attempts == 1


def test_redrive_dead_with_no_dead_jobs_prints_zero_and_exits_0(
    cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    cli_db.enqueue(Job(task="still-queued"))
    assert run_json(capsys, "redrive-dead") == {"redriven": 0}


def test_redrive_dead_takes_the_newest_up_to_the_limit_of_one_queue_or_all(
    cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    kill(cli_db, "a")
    kill(cli_db, "m1", queue="mail")
    kill(cli_db, "m2", queue="mail")
    kill(cli_db, "b")
    assert run_json(capsys, "redrive-dead", "--queue", "nothing-here") == {"redriven": 0}
    assert run_json(capsys, "redrive-dead", "--queue", "mail", "--limit", "1") == {"redriven": 1}
    assert [j["task"] for j in run_json_list(capsys, "dead")] == ["b", "m1", "a"]  # m2 went
    assert run_json(capsys, "redrive-dead", "--limit", "2") == {"redriven": 2}
    assert [j["task"] for j in run_json_list(capsys, "dead")] == ["a"]  # b and m1 went
    assert run_json(capsys, "redrive-dead") == {"redriven": 1}
    assert run_json_list(capsys, "dead") == []


def test_redrive_dead_with_an_empty_queue_names_the_queue_called_empty(
    cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    """As for `dead`, `--queue ""` is the queue `""`, not every queue."""
    dead = kill(cli_db, "in-default")
    assert run_json(capsys, "redrive-dead", "--queue", "") == {"redriven": 0}
    stored = cli_db.get(dead.id)
    assert stored is not None and stored.status is JobStatus.DEAD
    assert run_json(capsys, "redrive-dead") == {"redriven": 1}


def test_redrive_dead_limits_to_100_by_default(
    cli_db: PostgresBackend, jobs_conninfo: str, capsys: pytest.CaptureFixture[str]
) -> None:
    with psycopg.connect(jobs_conninfo) as conn:
        conn.execute(
            "INSERT INTO taskq_jobs (id, queue, task, payload, status, attempts, max_attempts,"
            " run_at) SELECT gen_random_uuid(), 'default', 't', '{}', 'dead', 1, 1, now()"
            " FROM generate_series(1, 101)"
        )
    assert run_json(capsys, "redrive-dead") == {"redriven": 100}
    assert len(run_json_list(capsys, "dead")) == 1
    assert run_json(capsys, "redrive-dead", "--limit", "5") == {"redriven": 1}


def test_redrive_dead_prints_only_the_count(
    cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    kill(cli_db, "boom")
    code, out, err = run(capsys, "redrive-dead")
    assert (code, err) == (0, "")
    assert out == '{\n  "redriven": 1\n}\n'  # indented, like every other command (D016)


# --- queue statistics: `stats` (D029, D030) ---


def status_counts(
    *, queued: int = 0, running: int = 0, succeeded: int = 0, dead: int = 0
) -> dict[str, int]:
    return {"queued": queued, "running": running, "succeeded": succeeded, "dead": dead}


AGE_KEY = "oldest_due_age_seconds"


def counts_only(stats: dict[str, Any]) -> dict[str, int]:
    """What `stats` printed minus its age (D046), after checking the age is a number >= 0.

    Jobs that are due have an age that grows with the clock, so most tests of the counts
    compare these and leave the age to the tests below.
    """
    age = stats[AGE_KEY]
    assert isinstance(age, float) and age >= 0
    return {key: value for key, value in stats.items() if key != AGE_KEY}


def with_age(counts: dict[str, int], age: float = 0.0) -> dict[str, Any]:
    """`counts` as `stats` prints them: the age comes last (D046)."""
    return {**counts, AGE_KEY: age}


def test_stats_on_an_empty_database_prints_every_status_as_zero(
    cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    assert run_json(capsys, "stats") == with_age(status_counts())


def test_stats_sums_every_queue_unless_one_is_named(
    cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    # "default": one succeeded, one running, one queued and one dead. "mail": two queued, one dead.
    kill(cli_db, "dead-default")
    kill(cli_db, "dead-mail", queue="mail")
    for task in ("succeeds", "stays-running", "stays-queued"):
        cli_db.enqueue(Job(task=task))
    done = cli_db.claim("default")
    assert done is not None
    cli_db.ack(done)
    assert cli_db.claim("default") is not None
    for task in ("m1", "m2"):
        cli_db.enqueue(Job(task=task, queue="mail"))

    total = counts_only(run_json(capsys, "stats"))
    assert total == status_counts(queued=3, running=1, succeeded=1, dead=2)
    default = counts_only(run_json(capsys, "stats", "--queue", "default"))
    assert default == status_counts(queued=1, running=1, succeeded=1, dead=1)
    assert counts_only(run_json(capsys, "stats", "--queue", "mail")) == status_counts(
        queued=2, dead=1
    )


def test_stats_for_a_queue_with_no_jobs_prints_zeros_and_succeeds(
    cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    cli_db.enqueue(Job(task="t"))
    code, out, err = run(capsys, "stats", "--queue", "nothing-here")
    assert (code, err) == (0, "")
    assert json.loads(out) == with_age(status_counts())


def test_stats_treats_an_empty_queue_name_as_a_queue_not_as_all_queues(
    cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    cli_db.enqueue(Job(task="t"))
    cli_db.enqueue(Job(task="t", queue=""))
    cli_db.enqueue(Job(task="t", queue=""))
    assert counts_only(run_json(capsys, "stats", "--queue", "")) == status_counts(queued=2)


def test_stats_by_queue_on_an_empty_database_prints_an_empty_object(
    cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    code, out, err = run(capsys, "stats", "--by-queue")
    assert (code, err) == (0, "")
    assert json.loads(out) == {}


def test_stats_by_queue_prints_every_status_for_each_queue_that_has_jobs(
    cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    # Same jobs as the sum test above: "default" has one of each of succeeded, running,
    # queued and dead; "mail" has two queued and one dead; "empty" never had a job.
    kill(cli_db, "dead-default")
    kill(cli_db, "dead-mail", queue="mail")
    for task in ("succeeds", "stays-running", "stays-queued"):
        cli_db.enqueue(Job(task=task))
    done = cli_db.claim("default")
    assert done is not None
    cli_db.ack(done)
    assert cli_db.claim("default") is not None
    for task in ("m1", "m2"):
        cli_db.enqueue(Job(task=task, queue="mail"))

    code, out, err = run(capsys, "stats", "--by-queue")
    assert (code, err) == (0, "")
    by_queue = {queue: counts_only(entry) for queue, entry in json.loads(out).items()}
    assert by_queue == {
        "default": status_counts(queued=1, running=1, succeeded=1, dead=1),
        "mail": status_counts(queued=2, dead=1),
    }
    assert "empty" not in by_queue  # no jobs, so no entry (D029)
    # Every status is a key even where its count is 0, in the order of the plain `stats`.
    assert [list(counts) for counts in by_queue.values()] == [list(status_counts())] * 2
    # What the other forms print is these counts added up, or one entry of them.
    assert counts_only(run_json(capsys, "stats")) == {
        status: sum(counts[status] for counts in by_queue.values()) for status in status_counts()
    }
    assert counts_only(run_json(capsys, "stats", "--queue", "mail")) == by_queue["mail"]


def test_stats_by_queue_lists_the_queues_in_name_order(
    cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    # `Backend.stats` lists queues by name, by code point (D029), and the command prints them
    # in that order: "Zebra" before "alpha", the empty name first.
    names = ["mail", "Zebra", "alpha", "", "mail2", "\u00e9clair", "a/b"]
    for name in reversed(names):
        # Not due, so every age is 0.0 and two runs print the same text.
        cli_db.enqueue(Job(task="t", queue=name, run_at=datetime.now(UTC) + timedelta(days=1)))
    code, out, err = run(capsys, "stats", "--by-queue")
    assert (code, err) == (0, "")
    assert list(json.loads(out)) == sorted(names)
    assert out == run(capsys, "stats", "--by-queue")[1]


def test_stats_by_queue_keeps_the_empty_queue_name_as_a_key(
    cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    cli_db.enqueue(Job(task="t"))
    cli_db.enqueue(Job(task="t", queue=""))
    by_queue = run_json(capsys, "stats", "--by-queue")
    assert {queue: counts_only(entry) for queue, entry in by_queue.items()} == {
        "": status_counts(queued=1),
        "default": status_counts(queued=1),
    }


def test_stats_by_queue_and_queue_together_are_refused_before_the_database_is_used(
    no_database_url: None, capsys: pytest.CaptureFixture[str]
) -> None:
    # No DATABASE_URL is set: if the options were accepted, the error would be about that.
    with pytest.raises(SystemExit) as excinfo:
        main(["stats", "--by-queue", "--queue", "mail"])
    assert excinfo.value.code == 2
    err = capsys.readouterr().err
    assert "not allowed with argument" in err
    assert "--by-queue" in err and "--queue" in err
    assert "DATABASE_URL" not in err


# --- the age of the oldest due job in `stats` (D034, D046) ---


def enqueue_due(backend: PostgresBackend, queue: str, minutes_ago: float, **fields: Any) -> None:
    run_at = datetime.now(UTC) - timedelta(minutes=minutes_ago)
    backend.enqueue(Job(task="t", queue=queue, run_at=run_at, **fields))


def assert_age(actual: float, minutes: float) -> None:
    """`actual` seconds is `minutes` plus the little that passed since the job was enqueued."""
    assert minutes * 60 <= actual < minutes * 60 + 300


def test_stats_reports_how_long_the_oldest_due_job_has_waited(
    cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    enqueue_due(cli_db, "mail", 120)
    enqueue_due(cli_db, "mail", 60, priority=9)  # newer and more urgent: not the oldest
    enqueue_due(cli_db, "images", 30)

    assert_age(run_json(capsys, "stats", "--queue", "mail")[AGE_KEY], 120)
    assert_age(run_json(capsys, "stats", "--queue", "images")[AGE_KEY], 30)
    # Over every queue it is the oldest of them, not their sum.
    assert_age(run_json(capsys, "stats")[AGE_KEY], 120)
    by_queue = run_json(capsys, "stats", "--by-queue")
    assert list(by_queue) == ["images", "mail"]
    assert_age(by_queue["images"][AGE_KEY], 30)
    assert_age(by_queue["mail"][AGE_KEY], 120)


def test_stats_age_is_zero_where_no_job_is_due(
    cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    enqueue_due(cli_db, "later", -60)  # due in an hour
    enqueue_due(cli_db, "busy", 10)
    assert cli_db.claim("busy") is not None  # running: nothing waits
    kill(cli_db, "dead-job", queue="gone")
    cli_db.enqueue(Job(task="t", queue="done"))
    done = cli_db.claim("done")
    assert done is not None
    cli_db.ack(done)

    by_queue = run_json(capsys, "stats", "--by-queue")
    assert list(by_queue) == ["busy", "done", "gone", "later"]
    assert [entry[AGE_KEY] for entry in by_queue.values()] == [0.0] * 4
    assert run_json(capsys, "stats")[AGE_KEY] == 0.0
    assert run_json(capsys, "stats", "--queue", "later")[AGE_KEY] == 0.0
    assert run_json(capsys, "stats", "--queue", "nothing-here")[AGE_KEY] == 0.0


def test_stats_age_is_a_json_number_after_the_unchanged_counts(
    cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    enqueue_due(cli_db, "mail", 5)
    code, out, err = run(capsys, "stats")
    assert (code, err) == (0, "")
    printed = json.loads(out)
    # The four counts keep their names and order (D016, D030); the age follows them.
    assert list(printed) == ["queued", "running", "succeeded", "dead", AGE_KEY]
    assert isinstance(printed[AGE_KEY], float)
    assert f'"{AGE_KEY}": ' in out and f'"{AGE_KEY}": "' not in out  # a number, not a string
    assert_age(printed[AGE_KEY], 5)
    by_queue = run_json(capsys, "stats", "--by-queue")
    assert list(by_queue["mail"]) == ["queued", "running", "succeeded", "dead", AGE_KEY]


def test_stats_age_counts_a_requeued_job_from_its_run_at(
    cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    # `fail` without `retry_at` keeps `run_at`, so the time the attempt ran is in the age (D034).
    enqueue_due(cli_db, "mail", 45)
    claimed = cli_db.claim("mail")
    assert claimed is not None
    cli_db.fail(claimed, "boom")
    printed = run_json(capsys, "stats", "--queue", "mail")
    assert printed["queued"] == 1
    assert_age(printed[AGE_KEY], 45)


def test_stats_by_queue_reads_each_queue_once_and_no_more_than_the_counts_name(
    cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    # Queue names come from the one `stats()` read; a probe is made for each of them only.
    for queue in ("a", "b"):
        enqueue_due(cli_db, queue, 1)
    probed: list[str] = []
    real = PostgresBackend.oldest_due_age

    def spy(self: PostgresBackend, queue: str, now: datetime | None = None) -> timedelta | None:
        probed.append(queue)
        return real(self, queue, now)

    monkeypatch.setattr(PostgresBackend, "oldest_due_age", spy)
    run_json(capsys, "stats", "--by-queue")
    assert probed == ["a", "b"]
    probed.clear()
    run_json(capsys, "stats", "--queue", "nothing-here")  # no jobs: no probe
    assert probed == []


# --- rate limits: `rate-limit set`, `show` and `clear` (D026, D027) ---


def test_a_burst_the_column_cannot_hold_exits_2_and_changes_nothing(
    cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    code, out, err = run(capsys, "rate-limit", "set", "q", "--rate", "5", "--burst", str(2**31))
    assert (code, out) == (2, "")
    assert err.startswith("error: burst must be between 1 and ")
    assert cli_db.get_rate_limit("q") is None


def test_set_stores_the_limit_and_prints_it(
    cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    data = run_json(capsys, "rate-limit", "set", "mail", "--rate", "10", "--burst", "20")
    assert data == {"queue": "mail", "rate": 10.0, "burst": 20}
    assert cli_db.get_rate_limit("mail") == RateLimit(rate=10, burst=20)
    assert cli_db.get_rate_limit("default") is None  # another queue is not limited


def test_set_takes_a_fractional_rate_and_the_largest_burst(
    cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    argv = ["rate-limit", "set", "slow", "--rate", "0.5", "--burst", str(MAX_BURST)]
    assert run_json(capsys, *argv) == {"queue": "slow", "rate": 0.5, "burst": MAX_BURST}
    assert run_json(capsys, "rate-limit", "set", "slow", "--rate", ".25e1", "--burst", "1") == {
        "queue": "slow",
        "rate": 2.5,
        "burst": 1,
    }


def test_set_replaces_a_limit(cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]) -> None:
    run_json(capsys, "rate-limit", "set", "mail", "--rate", "10", "--burst", "20")
    run_json(capsys, "rate-limit", "set", "mail", "--rate", "1", "--burst", "2")
    assert cli_db.get_rate_limit("mail") == RateLimit(rate=1, burst=2)


def test_a_limit_set_here_is_enforced_by_claim(
    cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    for _ in range(3):
        cli_db.enqueue(Job(task="t", queue="mail"))
    run_json(capsys, "rate-limit", "set", "mail", "--rate", "0.001", "--burst", "2")
    assert cli_db.claim("mail") is not None
    assert cli_db.claim("mail") is not None
    assert cli_db.claim("mail") is None  # a token takes 1000 s to come back


def test_setting_the_same_limit_again_does_not_refill_the_bucket(
    cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    """A script that sets its limits at every start must not hand out a burst each time (D026)."""
    for _ in range(3):
        cli_db.enqueue(Job(task="t", queue="mail"))
    argv = ["rate-limit", "set", "mail", "--rate", "0.001", "--burst", "2"]
    run_json(capsys, *argv)
    assert cli_db.claim("mail") is not None
    assert cli_db.claim("mail") is not None
    run_json(capsys, *argv)
    assert cli_db.claim("mail") is None


def test_raising_a_limit_does_not_top_up_the_bucket_but_clear_then_set_does(
    cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    for _ in range(4):
        cli_db.enqueue(Job(task="t", queue="mail"))
    run_json(capsys, "rate-limit", "set", "mail", "--rate", "0.001", "--burst", "1")
    assert cli_db.claim("mail") is not None
    run_json(capsys, "rate-limit", "set", "mail", "--rate", "0.001", "--burst", "5")
    assert cli_db.claim("mail") is None  # raised, not refilled
    run_json(capsys, "rate-limit", "clear", "mail")
    run_json(capsys, "rate-limit", "set", "mail", "--rate", "0.001", "--burst", "2")
    assert cli_db.claim("mail") is not None  # a new limit starts full
    assert cli_db.claim("mail") is not None
    assert cli_db.claim("mail") is None


def test_show_prints_the_limit_in_the_shape_set_printed(
    cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    printed = run_json(capsys, "rate-limit", "set", "mail", "--rate", "10", "--burst", "20")
    assert run_json(capsys, "rate-limit", "show", "mail") == printed


def test_show_exits_1_for_a_queue_without_a_limit(
    cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    cli_db.set_rate_limit("other", RateLimit(rate=1, burst=1))
    code, out, err = run(capsys, "rate-limit", "show", "mail")
    assert (code, out) == (1, "")
    assert err == "error: queue 'mail' has no rate limit\n"


def test_clear_lifts_the_limit(cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]) -> None:
    for _ in range(3):
        cli_db.enqueue(Job(task="t", queue="mail"))
    cli_db.set_rate_limit("mail", RateLimit(rate=0.001, burst=1))
    cli_db.set_rate_limit("other", RateLimit(rate=1, burst=1))
    assert cli_db.claim("mail") is not None
    assert cli_db.claim("mail") is None
    data = run_json(capsys, "rate-limit", "clear", "mail")
    assert data == {"queue": "mail", "rate": None, "burst": None}
    assert cli_db.get_rate_limit("mail") is None
    assert cli_db.claim("mail") is not None  # no cap now
    assert cli_db.get_rate_limit("other") == RateLimit(rate=1, burst=1)
    assert run(capsys, "rate-limit", "show", "mail")[0] == 1


def test_clear_on_a_queue_without_a_limit_succeeds(
    cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    for _ in range(2):  # a script can run it again and again
        assert run_json(capsys, "rate-limit", "clear", "mail") == {
            "queue": "mail",
            "rate": None,
            "burst": None,
        }


def test_a_queue_name_with_odd_characters_round_trips(
    cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    queue = "tenant/42 mail—é"
    run_json(capsys, "rate-limit", "set", queue, "--rate", "3", "--burst", "3")
    assert run_json(capsys, "rate-limit", "show", queue)["queue"] == queue
    assert cli_db.get_rate_limit(queue) == RateLimit(rate=3, burst=3)


def test_python_dash_m_taskq_runs_main(
    cli_db: PostgresBackend, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    job = cli_db.enqueue(Job(task="t"))
    monkeypatch.setattr(sys, "argv", ["taskq", "get", str(job.id)])
    with pytest.raises(SystemExit) as excinfo:
        runpy.run_module("taskq", run_name="__main__")
    assert excinfo.value.code == 0
    assert json.loads(capsys.readouterr().out)["id"] == str(job.id)


# --- worker ---

TIMEOUT = 10.0


@pytest.fixture
def memory_backend(monkeypatch: pytest.MonkeyPatch) -> InMemoryBackend:
    """An in-memory backend standing in for the CLI's Postgres one."""
    backend = InMemoryBackend()
    monkeypatch.setattr(cli, "_backend", lambda: backend)
    return backend


@pytest.fixture
def stop_called(monkeypatch: pytest.MonkeyPatch) -> threading.Event:
    """Set once a signal has reached `WorkerPool.stop`, so a handler can wait for it."""
    called = threading.Event()
    original = WorkerPool.stop

    def stop(self: WorkerPool) -> None:
        original(self)
        called.set()

    monkeypatch.setattr(WorkerPool, "stop", stop)
    return called


@pytest.mark.parametrize(
    ("argv", "message"),
    [
        (["--registry", "worker_app"], "MODULE:ATTR"),
        (["--registry", ":registry"], "MODULE:ATTR"),
        (["--registry", "no_such_module_xyz:registry"], "cannot import 'no_such_module_xyz'"),
        (["--registry", "worker_app:missing"], "no attribute 'missing'"),
        (["--registry", "worker_app:not_a_registry"], "not a TaskRegistry"),
        (["--registry", "worker_app:hook"], "not a TaskRegistry"),
    ],
)
def test_worker_rejects_a_registry_it_cannot_load(
    capsys: pytest.CaptureFixture[str], no_database_url: None, argv: list[str], message: str
) -> None:
    code, out, err = run(capsys, "worker", *argv)

    assert code == 2
    assert out == ""
    assert message in err


def test_worker_passes_max_run_time_to_the_pool(
    capsys: pytest.CaptureFixture[str],
    memory_backend: InMemoryBackend,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: list[timedelta | None] = []
    real = cli.WorkerPool

    def spy(*args: Any, **kwargs: Any) -> WorkerPool:
        seen.append(kwargs["max_run_time"])
        return real(*args, **kwargs)  # type: ignore[no-any-return]

    monkeypatch.setattr(cli, "WorkerPool", spy)
    monkeypatch.setattr(WorkerPool, "run", lambda self: True)

    assert run(capsys, "worker", "--registry", "worker_app:registry")[0] == 0
    code, _, err = run(
        capsys, "worker", "--registry", "worker_app:registry", "--max-run-time", "3600"
    )

    assert code == 0, err
    assert seen == [None, timedelta(hours=1)]


def test_worker_names_the_setting_when_the_limit_is_below_the_visibility_timeout(
    capsys: pytest.CaptureFixture[str], memory_backend: InMemoryBackend
) -> None:
    code, _, err = run(
        capsys, "worker", "--registry", "worker_app:registry", "--max-run-time", "10"
    )
    assert code == 2
    assert err.startswith("error: max_run_time must be at least the visibility timeout")


@pytest.mark.parametrize(
    "option",
    [
        ["--workers", "0"],
        ["--reap-interval", "0"],
        ["--reap-interval", "nan"],
        ["--reap-interval", "inf"],
        ["--reap-interval", "soon"],
        ["--visibility-timeout", "0"],
        ["--visibility-timeout", "-5"],
        ["--visibility-timeout", "nan"],
        ["--visibility-timeout", "inf"],
        ["--visibility-timeout", "1e30"],
        ["--max-run-time", "0"],
        ["--max-run-time", "-5"],
        ["--max-run-time", "nan"],
        ["--max-run-time", "inf"],
        ["--max-run-time", "soon"],
        # timedelta cannot hold it (OverflowError). Limits that timedelta holds but a
        # datetime cannot add are no limit instead, see test_heartbeat.py.
        ["--max-run-time", "1e30"],
        # Shorter than the default visibility timeout (300 s), and than one given.
        ["--max-run-time", "299"],
        ["--visibility-timeout", "60", "--max-run-time", "59"],
        ["--shutdown-timeout", "-1"],
        ["--shutdown-timeout", "nan"],
        ["--shutdown-timeout", "inf"],
    ],
)
def test_worker_rejects_invalid_settings(
    capsys: pytest.CaptureFixture[str], memory_backend: InMemoryBackend, option: list[str]
) -> None:
    # Every one is a usage error (exit 2) with a one-line message, never a traceback.
    try:
        code, _, err = run(capsys, "worker", "--registry", "worker_app:registry", *option)
    except SystemExit as exc:  # argparse rejects the value itself
        code, err = int(exc.code or 0), capsys.readouterr().err

    assert code == 2
    assert "Traceback" not in err
    assert "error" in err


@pytest.mark.parametrize(
    ("queue", "message"),
    [
        ("\udcff", "queue must be valid Unicode text"),
        ("a\x00b", "queue must not contain NUL characters"),
    ],
    ids=["lone-surrogate", "nul"],
)
def test_worker_refuses_a_queue_name_postgres_cannot_store(
    capsys: pytest.CaptureFixture[str],
    no_database_url: None,
    monkeypatch: pytest.MonkeyPatch,
    queue: str,
    message: str,
) -> None:
    """Exit 2 before the registry is imported, the database is looked at or any worker starts,
    not a thread that fails on its first claim (D044)."""

    def run_pool(self: WorkerPool) -> bool:
        raise AssertionError("the pool must not start")  # a real run would never return

    monkeypatch.setattr(WorkerPool, "run", run_pool)
    code, out, err = run(capsys, "worker", "--registry", "worker_app:registry", "--queue", queue)
    assert (code, out) == (2, "")
    assert err == f"error: {message}\n"


def test_worker_needs_a_registry_and_a_database_url(
    capsys: pytest.CaptureFixture[str], no_database_url: None
) -> None:
    with pytest.raises(SystemExit) as exc_info:
        main(["worker"])
    assert exc_info.value.code == 2
    capsys.readouterr()

    code, _, err = run(capsys, "worker", "--registry", "worker_app:registry")
    assert code == 2
    assert "DATABASE_URL is not set" in err


def test_worker_stops_on_sigterm_and_lets_the_running_job_finish(
    capsys: pytest.CaptureFixture[str],
    memory_backend: InMemoryBackend,
    stop_called: threading.Event,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    finished: list[uuid.UUID] = []
    handlers_restored: list[bool] = []
    before = {sig: signal.getsignal(sig) for sig in (signal.SIGINT, signal.SIGTERM)}

    def hook(job: Job) -> None:
        os.kill(os.getpid(), signal.SIGTERM)
        assert stop_called.wait(TIMEOUT), "SIGTERM did not stop the pool"
        # The first signal gives the previous handlers back, so a second one aborts.
        handlers_restored.append(
            all(signal.getsignal(sig) is handler for sig, handler in before.items())
        )
        finished.append(job.id)

    monkeypatch.setattr(worker_app, "hook", hook)
    jobs = [memory_backend.enqueue(Job(task="work")) for _ in range(3)]

    code, _, err = run(capsys, "worker", "--registry", "worker_app:registry", "--workers", "1")

    assert code == 0, err
    stored = [memory_backend.get(job.id) for job in jobs]
    assert [j.status for j in stored if j is not None] == [
        JobStatus.SUCCEEDED,
        JobStatus.QUEUED,
        JobStatus.QUEUED,
    ]
    assert finished == [jobs[0].id]
    assert handlers_restored == [True]
    assert {sig: signal.getsignal(sig) for sig in before} == before


def test_worker_exits_1_when_jobs_outlive_the_shutdown_timeout(
    capsys: pytest.CaptureFixture[str],
    memory_backend: InMemoryBackend,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    release = threading.Event()

    def hook(job: Job) -> None:
        os.kill(os.getpid(), signal.SIGINT)
        release.wait(TIMEOUT)

    monkeypatch.setattr(worker_app, "hook", hook)
    job = memory_backend.enqueue(Job(task="work"))

    try:
        code, _, err = run(
            capsys,
            "worker",
            "--registry",
            "worker_app:registry",
            "--workers",
            "1",
            "--shutdown-timeout",
            "0.05",
        )
        assert code == 1
        assert "still running" in err
        stored = memory_backend.get(job.id)
        assert stored is not None
        assert stored.status is JobStatus.RUNNING
    finally:
        release.set()
        join_taskq_threads(TIMEOUT)


def test_worker_runs_jobs_on_postgres(
    capsys: pytest.CaptureFixture[str],
    cli_db: PostgresBackend,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def hook(job: Job) -> None:
        os.kill(os.getpid(), signal.SIGTERM)

    monkeypatch.setattr(worker_app, "hook", hook)
    job = cli_db.enqueue(Job(task="work", payload={"n": 1}))

    code, _, err = run(capsys, "worker", "--registry", "worker_app:registry", "--workers", "1")

    assert code == 0, err
    stored = cli_db.get(job.id)
    assert stored is not None
    assert stored.status is JobStatus.SUCCEEDED


def test_a_second_signal_aborts_a_shutdown_that_is_waiting_on_a_stuck_job(
    memory_backend: InMemoryBackend,
    stop_called: threading.Event,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    release = threading.Event()

    def hook(job: Job) -> None:
        os.kill(os.getpid(), signal.SIGTERM)
        assert stop_called.wait(TIMEOUT)
        os.kill(os.getpid(), signal.SIGINT)  # the previous handler is back: Ctrl-C
        release.wait(TIMEOUT)

    monkeypatch.setattr(worker_app, "hook", hook)
    memory_backend.enqueue(Job(task="work"))

    try:
        with pytest.raises(KeyboardInterrupt):
            main(["worker", "--registry", "worker_app:registry", "--workers", "1"])
    finally:
        release.set()
        join_taskq_threads(TIMEOUT)


def test_worker_exits_1_when_the_tables_are_missing(
    capsys: pytest.CaptureFixture[str], database_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    with fresh_schema(database_url) as conninfo:  # a schema nobody has migrated
        monkeypatch.setenv("DATABASE_URL", conninfo)

        code, _, err = run(capsys, "worker", "--registry", "worker_app:registry")

    assert code == 1
    assert "taskq tables are missing" in err


# --- worker logging ---


@contextlib.contextmanager
def root_logging(*handlers: logging.Handler) -> Iterator[None]:
    """Give the root logger only `handlers`, as in a new process, then restore it.

    pytest hangs handlers of its own on the root logger, which would otherwise
    look like an application that had configured logging. Entered inside the
    test body so that they are back before pytest removes them.
    """
    root = logging.getLogger()
    saved, level = root.handlers, root.level
    root.handlers = list(handlers)
    try:
        yield
    finally:
        root.handlers = saved
        root.setLevel(level)


def run_one_job(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    backend: InMemoryBackend,
    job: Job,
    *argv: str,
    handlers: Sequence[logging.Handler] = (),
) -> str:
    """Run `taskq worker` until it has finished `job`; return its stderr."""
    finished = threading.Event()
    original = WorkerPool.__init__

    def init(self: WorkerPool, *args: Any, **kwargs: Any) -> None:
        theirs = kwargs.pop("observer", None)  # keep any observer the command passes

        def stop_after_the_attempt(attempt: AttemptResult) -> None:
            if theirs is not None:
                theirs(attempt)
            finished.set()
            self.stop()

        original(self, *args, **kwargs, observer=stop_after_the_attempt)

    monkeypatch.setattr(WorkerPool, "__init__", init)
    backend.enqueue(job)
    with root_logging(*handlers):
        code, _, err = run(
            capsys,
            "worker",
            "--registry",
            "worker_app:registry",
            "--workers",
            "1",
            *argv,
        )
    assert code == 0, err
    assert finished.is_set()
    return err


def test_worker_logs_fields_as_text_by_default(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    memory_backend: InMemoryBackend,
) -> None:
    job = Job(task="work")

    err = run_one_job(capsys, monkeypatch, memory_backend, job)

    (line,) = [line for line in err.splitlines() if "job attempt finished" in line]
    assert (
        f" INFO taskq.worker: job attempt finished: succeeded job_id={job.id} "
        "queue=default task=work attempt=1 outcome=succeeded duration_ms="
    ) in line


def test_worker_logs_one_json_object_per_line(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    memory_backend: InMemoryBackend,
) -> None:
    # No handler has this name, so it reaches the record's `task` and `error`.
    task = 'no\n{"level": "forged"}'
    job = Job(task=task, max_attempts=1)

    err = run_one_job(capsys, monkeypatch, memory_backend, job, "--log-format", "json")

    entries = [json.loads(line) for line in err.splitlines()]
    assert {entry["logger"] for entry in entries} == {"taskq.pool", "taskq.worker"}
    (entry,) = [e for e in entries if e["message"].startswith("job attempt finished")]
    # These names are an interface (D035).
    assert set(entry) == {
        "timestamp",
        "level",
        "logger",
        "message",
        "job_id",
        "queue",
        "task",
        "attempt",
        "outcome",
        "duration_ms",
        "error",
    }
    assert entry["level"] == "ERROR"
    assert entry["job_id"] == str(job.id)
    assert entry["task"] == task
    assert entry["outcome"] == "dead"


@pytest.mark.parametrize(
    ("argv", "warned"), [([], False), (["--log-format", "json"], True)], ids=["default", "asked"]
)
def test_worker_leaves_logging_the_application_configured(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    memory_backend: InMemoryBackend,
    argv: list[str],
    warned: bool,
) -> None:
    written = io.StringIO()
    theirs = logging.StreamHandler(written)
    theirs.setFormatter(logging.Formatter("theirs: %(message)s"))
    job = Job(task="unknown", max_attempts=1)  # dead at once, logged at ERROR

    err = run_one_job(capsys, monkeypatch, memory_backend, job, *argv, handlers=[theirs])

    assert "theirs: job attempt finished: dead" in written.getvalue().splitlines()
    assert "job attempt finished" not in err
    assert ("warning: --log-format is ignored" in err) is warned


def test_worker_rejects_an_unknown_log_format(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as exc_info:
        main(["worker", "--registry", "worker_app:registry", "--log-format", "yaml"])

    assert exc_info.value.code == 2
    assert "invalid choice: 'yaml'" in capsys.readouterr().err


# --- worker metrics endpoint ---


@pytest.fixture
def metrics_servers(monkeypatch: pytest.MonkeyPatch) -> list[MetricsServer]:
    """Every `MetricsServer` the command creates, so a test can find the port it got."""
    created: list[MetricsServer] = []

    class Recording(MetricsServer):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, **kwargs)
            created.append(self)

    monkeypatch.setattr(cli, "MetricsServer", Recording)
    return created


def metrics_thread_names() -> list[str]:
    return [t.name for t in threading.enumerate() if t.name == "taskq-metrics"]


@pytest.mark.parametrize(
    ("argv", "host"),
    [
        (["--metrics-port", "0"], "127.0.0.1"),
        (["--metrics-port", "0", "--metrics-host", "0.0.0.0"], "0.0.0.0"),
    ],
    ids=["default-host", "other-host"],
)
def test_worker_serves_its_attempt_totals_while_it_runs(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    memory_backend: InMemoryBackend,
    metrics_servers: list[MetricsServer],
    argv: list[str],
    host: str,
) -> None:
    scraped: list[tuple[int, str, str]] = []
    original = WorkerPool.__init__

    def init(self: WorkerPool, *args: Any, **kwargs: Any) -> None:
        counted = kwargs.pop("observer")
        assert counted is not None  # the command's own AttemptMetrics

        def scrape_then_stop(attempt: AttemptResult) -> None:
            counted(attempt)
            _, port = metrics_servers[0].address
            status, headers, body = request(("127.0.0.1", port))
            scraped.append((status, headers["Content-Type"], body.decode()))
            self.stop()

        original(self, *args, **kwargs, observer=scrape_then_stop)

    monkeypatch.setattr(WorkerPool, "__init__", init)
    memory_backend.enqueue(Job(task="work"))

    with root_logging():
        code, _, err = run(
            capsys, "worker", "--registry", "worker_app:registry", "--workers", "1", *argv
        )

    assert code == 0, err
    ((status, content_type, body),) = scraped
    assert status == 200
    assert content_type == CONTENT_TYPE
    assert 'taskq_attempts_total{queue="default",task="work",outcome="succeeded"} 1\n' in body
    assert 'taskq_attempt_duration_seconds_count{queue="default",task="work",' in body
    (server,) = metrics_servers
    assert server.address[0] == host
    # It says where it listens, since port 0 is a choice made by the system.
    assert f"metrics server listening host={host} port={server.address[1]}" in err
    # It went away with the pool: no thread, no listener.
    assert metrics_thread_names() == []
    with pytest.raises(ConnectionRefusedError):
        socket.create_connection(("127.0.0.1", server.address[1]), timeout=TIMEOUT)


def test_worker_serves_no_metrics_unless_asked(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    memory_backend: InMemoryBackend,
    metrics_servers: list[MetricsServer],
) -> None:
    given: list[object] = []
    original = WorkerPool.__init__

    def init(self: WorkerPool, *args: Any, **kwargs: Any) -> None:
        given.append(kwargs.pop("observer", "not passed"))
        original(self, *args, **kwargs, observer=lambda attempt: self.stop())

    monkeypatch.setattr(WorkerPool, "__init__", init)
    memory_backend.enqueue(Job(task="work"))

    code, _, err = run(capsys, "worker", "--registry", "worker_app:registry", "--workers", "1")

    assert code == 0, err
    assert metrics_servers == []
    assert given == [None]  # not even an AttemptMetrics is kept


def test_worker_exits_1_before_claiming_anything_when_the_metrics_port_is_taken(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    memory_backend: InMemoryBackend,
) -> None:
    def run_pool(self: WorkerPool) -> bool:
        raise AssertionError("the pool must not start")  # a real run would never return

    monkeypatch.setattr(WorkerPool, "run", run_pool)
    job = memory_backend.enqueue(Job(task="work"))

    with socket.socket() as taken:
        taken.bind(("127.0.0.1", 0))
        taken.listen()
        port = taken.getsockname()[1]

        code, out, err = run(
            capsys, "worker", "--registry", "worker_app:registry", "--metrics-port", str(port)
        )

    assert (code, out) == (1, "")
    (line,) = err.splitlines()
    assert line.startswith(f"error: cannot listen on 127.0.0.1:{port} for metrics: ")
    assert "in use" in line
    stored = memory_backend.get(job.id)
    assert stored is not None
    assert (stored.status, stored.attempts) == (JobStatus.QUEUED, 0)
    assert metrics_thread_names() == []


def test_worker_exits_1_when_the_metrics_host_cannot_be_used(
    capsys: pytest.CaptureFixture[str], memory_backend: InMemoryBackend
) -> None:
    host = "x" * 300  # a host name label is at most 63 characters
    code, out, err = run(
        capsys,
        "worker",
        "--registry",
        "worker_app:registry",
        "--metrics-port",
        "0",
        "--metrics-host",
        host,
    )

    assert (code, out) == (1, "")
    (line,) = err.splitlines()
    assert line.startswith(f"error: cannot listen on {host}:0 for metrics: ")


def test_worker_stops_the_metrics_server_when_the_pool_fails(
    monkeypatch: pytest.MonkeyPatch,
    memory_backend: InMemoryBackend,
    metrics_servers: list[MetricsServer],
) -> None:
    def run_pool(self: WorkerPool) -> bool:
        raise RuntimeError("pool failed")

    monkeypatch.setattr(WorkerPool, "run", run_pool)

    with pytest.raises(RuntimeError, match="pool failed"):
        main(["worker", "--registry", "worker_app:registry", "--metrics-port", "0"])

    (server,) = metrics_servers
    assert metrics_thread_names() == []
    with pytest.raises(ConnectionRefusedError):
        socket.create_connection(server.address, timeout=TIMEOUT)


@pytest.mark.parametrize(
    ("host", "message"),
    [
        ("", "--metrics-host must not be empty; use 0.0.0.0 to listen on every interface"),
        ("\udcff", "--metrics-host must be valid Unicode text"),
    ],
    ids=["empty", "lone-surrogate"],
)
def test_worker_refuses_a_metrics_host_that_does_not_mean_what_it_says(
    capsys: pytest.CaptureFixture[str],
    no_database_url: None,
    monkeypatch: pytest.MonkeyPatch,
    host: str,
    message: str,
) -> None:
    """Exit 2 before the registry is imported or any socket is opened (D045)."""
    opened: list[object] = []

    class Unused(MetricsServer):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            opened.append(args)
            super().__init__(*args, **kwargs)

    monkeypatch.setattr(cli, "MetricsServer", Unused)
    code, out, err = run(
        capsys,
        "worker",
        "--registry",
        "no_such_module_xyz:registry",  # would be exit 2 for another reason if it were reached
        "--metrics-port",
        "0",
        "--metrics-host",
        host,
    )

    assert (code, out) == (2, "")
    assert err == f"error: {message}\n"
    assert opened == []


def test_worker_refuses_a_metrics_host_without_a_metrics_port(
    capsys: pytest.CaptureFixture[str], no_database_url: None
) -> None:
    code, out, err = run(
        capsys, "worker", "--registry", "worker_app:registry", "--metrics-host", "0.0.0.0"
    )

    assert (code, out) == (2, "")
    assert err == "error: --metrics-host needs --metrics-port\n"


@pytest.mark.parametrize(
    "port", ["-1", "65536", "abc", "", "1.5", "1e3", " ", str(2**64), "9" * 5000]
)
def test_worker_rejects_a_metrics_port_that_is_not_a_port(
    capsys: pytest.CaptureFixture[str], port: str
) -> None:
    with pytest.raises(SystemExit) as exc_info:
        main(["worker", "--registry", "worker_app:registry", f"--metrics-port={port}"])

    assert exc_info.value.code == 2
    assert "argument --metrics-port:" in capsys.readouterr().err
