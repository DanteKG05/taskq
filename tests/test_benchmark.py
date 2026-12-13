"""benchmarks/throughput.py, run small, so it cannot rot unnoticed."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
import uuid
from pathlib import Path

import psycopg
import pytest
import throughput

from taskq import ClaimLostError, Job, PostgresBackend

SCRIPT = Path(__file__).parent.parent / "benchmarks" / "throughput.py"


@pytest.fixture
def created_schemas(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Names of the scratch schemas this test creates, and no one else's."""
    names: list[str] = []
    new_name = throughput._scratch_name

    def recording() -> str:
        names.append(new_name())
        return names[-1]

    monkeypatch.setattr(throughput, "_scratch_name", recording)
    return names


def _existing(database_url: str, schemas: list[str]) -> list[str]:
    with psycopg.connect(database_url, autocommit=True) as conn:
        query = "SELECT nspname FROM pg_namespace WHERE nspname = ANY(%s)"
        return [name for (name,) in conn.execute(query, (schemas,))]


def test_run_benchmark_measures_every_operation(
    database_url: str, created_schemas: list[str]
) -> None:
    result = throughput.run_benchmark(database_url, jobs=20, workers=3, future_jobs=3000)

    assert (result["jobs"], result["workers"]) == (20, 3)
    assert result["postgres_version"]
    for operation in ("connect", "enqueue", "claim", "ack"):
        stats = result[operation]
        assert 0 < stats["p50_ms"] <= stats["p95_ms"] <= stats["p99_ms"], operation
    assert result["enqueue"]["jobs_per_second"] > 0
    assert result["claim"]["jobs_per_second"] == result["ack"]["jobs_per_second"] > 0
    # The shape being measured is there: the claim has to read past the future jobs.
    priority = result["priority_claim"]
    assert priority["future_jobs"] == 3000
    assert (
        priority["behind_higher_priority"]["search_buffers"]
        > 2 * priority["one_priority"]["search_buffers"]
    )
    assert len(created_schemas) == 2
    assert _existing(database_url, created_schemas) == []


def test_script_prints_one_json_object(database_url: str) -> None:
    done = subprocess.run(
        [sys.executable, str(SCRIPT), "--jobs", "5", "--workers", "2", "--future-jobs", "0"],
        env={**os.environ, "DATABASE_URL": database_url},
        capture_output=True,
        text=True,
        timeout=120,
    )

    assert done.returncode == 0, done.stderr
    result = json.loads(done.stdout)
    assert result["jobs"] == 5
    assert "priority_claim" not in result


def _ack_that_does_nothing(backend: PostgresBackend, job: Job) -> None:
    pass


def _ack_that_loses_the_claim(backend: PostgresBackend, job: Job) -> None:
    raise ClaimLostError("claim lost")


@pytest.mark.parametrize(
    ("ack", "message"),
    [
        (_ack_that_does_nothing, "0 of 5 jobs ended succeeded"),
        (_ack_that_loses_the_claim, "claim lost"),
    ],
)
def test_main_fails_and_cleans_up_when_jobs_do_not_succeed(
    database_url: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    created_schemas: list[str],
    ack: object,
    message: str,
) -> None:
    monkeypatch.setenv("DATABASE_URL", database_url)
    monkeypatch.setattr(PostgresBackend, "ack", ack)

    assert throughput.main(["--jobs", "5", "--workers", "2", "--future-jobs", "0"]) == 1

    out, err = capsys.readouterr()
    assert out == ""
    assert message in err
    assert len(created_schemas) == 1
    assert _existing(database_url, created_schemas) == []


def test_an_error_in_one_thread_stops_the_others(
    database_url: str, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    claim = PostgresBackend.claim
    claimed: list[Job] = []

    def claim_failing_in_one_thread(backend: PostgresBackend, queue: str) -> Job | None:
        # The pool's second thread: its result is not the one awaited first.
        if threading.current_thread().name.endswith("_1"):
            raise psycopg.OperationalError("connection lost")
        job = claim(backend, queue)
        if job is not None:
            claimed.append(job)
        return job

    monkeypatch.setenv("DATABASE_URL", database_url)
    monkeypatch.setattr(PostgresBackend, "claim", claim_failing_in_one_thread)

    assert throughput.main(["--jobs", "200", "--workers", "2", "--future-jobs", "0"]) == 1

    assert "connection lost" in capsys.readouterr().err
    # The healthy thread gave up too, long before it had drained the queue.
    assert len(claimed) < 100


def test_nothing_is_written_if_the_connection_ignores_search_path(
    database_url: str, monkeypatch: pytest.MonkeyPatch, created_schemas: list[str]
) -> None:
    def never_migrate(conn: object) -> None:
        raise AssertionError("migrated outside the scratch schema")

    monkeypatch.setattr(throughput, "make_conninfo", lambda url, **ignored: url)
    monkeypatch.setattr(throughput, "migrate", never_migrate)

    with pytest.raises(throughput.BenchmarkError, match="ignored search_path"):
        throughput.run_benchmark(database_url, jobs=1, workers=1, future_jobs=0)

    assert _existing(database_url, created_schemas) == []


def test_a_job_claimed_twice_fails_the_check() -> None:
    first, second = uuid.uuid4(), uuid.uuid4()

    # Raises before it looks at the database, so the conninfo is never used.
    with pytest.raises(throughput.BenchmarkError, match="2 claims of 1 distinct"):
        throughput._verify("", [first, second], [first, first])


def test_main_needs_a_database_url(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.delenv("DATABASE_URL", raising=False)

    assert throughput.main([]) == 2
    assert "DATABASE_URL is not set" in capsys.readouterr().err


@pytest.mark.parametrize("option", ["--jobs=0", "--workers=0", "--future-jobs=-1", "--jobs=x"])
def test_main_rejects_bad_counts(option: str) -> None:
    with pytest.raises(SystemExit) as exit_info:
        throughput.main([option])

    assert exit_info.value.code == 2


def test_percentiles_are_nearest_rank() -> None:
    hundred = [n / 1000 for n in range(100, 0, -1)]  # 100 ms down to 1 ms

    assert throughput._percentiles(hundred) == {"p50_ms": 50.0, "p95_ms": 95.0, "p99_ms": 99.0}
    assert throughput._percentiles([0.002]) == {"p50_ms": 2.0, "p95_ms": 2.0, "p99_ms": 2.0}
