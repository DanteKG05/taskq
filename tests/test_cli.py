"""The `python -m taskq` command line, driven through `main(argv)`.

Argument and environment errors need no database. The rest run against the
Postgres test schema, which `DATABASE_URL` points at for the duration of a test.
"""

from __future__ import annotations

import json
import runpy
import sys
import uuid
from typing import Any

import psycopg
import pytest
from pg_env import fresh_schema

from taskq import Job, PostgresBackend
from taskq.cli import main
from taskq.job import job_to_dict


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
        ["get"],
        ["get", "not-a-uuid"],
        ["get", str(uuid.uuid4()), "extra"],
    ],
)
def test_bad_arguments_exit_2(argv: list[str], capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as excinfo:
        main(argv)
    assert excinfo.value.code == 2
    assert "usage:" in capsys.readouterr().err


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


@pytest.mark.parametrize("argv", [["enqueue", "t"], ["get", str(uuid.uuid4())]])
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
    "argv", [["enqueue", "report-\udcff"], ["enqueue", "t", "--queue", "\udcff"]]
)
def test_a_lone_surrogate_argument_exits_2(
    argv: list[str], cli_db: PostgresBackend, capsys: pytest.CaptureFixture[str]
) -> None:
    # TODO(#38): remove with the CLI's handler once Job rejects these up front.
    # Python decodes undecodable command-line bytes this way, and psycopg cannot
    # send the result.
    code, out, err = run(capsys, *argv)
    assert (code, out) == (2, "")
    assert err == "error: arguments must be valid Unicode text\n"


def test_an_unreachable_database_exits_1(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("DATABASE_URL", "postgresql://localhost:1/none?connect_timeout=2")
    code, out, err = run(capsys, "get", str(uuid.uuid4()))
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
    assert cli_db.claim("default") is not None  # a worker can take it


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


def test_an_unmigrated_database_says_to_run_the_migrations(
    database_url: str, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    with fresh_schema(database_url) as conninfo:
        monkeypatch.setenv("DATABASE_URL", conninfo)
        for argv in (["enqueue", "t"], ["get", str(uuid.uuid4())]):
            code, out, err = run(capsys, *argv)
            assert (code, out) == (1, "")
            assert "python -m taskq.migrate" in err


def test_python_dash_m_taskq_runs_main(
    cli_db: PostgresBackend, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    job = cli_db.enqueue(Job(task="t"))
    monkeypatch.setattr(sys, "argv", ["taskq", "get", str(job.id)])
    with pytest.raises(SystemExit) as excinfo:
        runpy.run_module("taskq", run_name="__main__")
    assert excinfo.value.code == 0
    assert json.loads(capsys.readouterr().out)["id"] == str(job.id)
