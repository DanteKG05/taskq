"""benchmarks/throughput.py, run small, so it cannot rot unnoticed."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import uuid
from pathlib import Path

import psycopg
import pytest
import throughput

from taskq import ClaimLostError, Job, PostgresBackend

SCRIPT = Path(__file__).parent.parent / "benchmarks" / "throughput.py"


def _scratch_schemas(database_url: str) -> set[str]:
    with psycopg.connect(database_url, autocommit=True) as conn:
        query = r"SELECT nspname FROM pg_namespace WHERE nspname LIKE 'taskq\_bench\_%'"
        rows = conn.execute(query)
        return {name for (name,) in rows}


def test_run_benchmark_measures_every_operation(database_url: str) -> None:
    before = _scratch_schemas(database_url)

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
    assert _scratch_schemas(database_url) <= before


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
    ack: object,
    message: str,
) -> None:
    before = _scratch_schemas(database_url)
    monkeypatch.setenv("DATABASE_URL", database_url)
    monkeypatch.setattr(PostgresBackend, "ack", ack)

    assert throughput.main(["--jobs", "5", "--workers", "2", "--future-jobs", "0"]) == 1

    out, err = capsys.readouterr()
    assert out == ""
    assert message in err
    assert _scratch_schemas(database_url) <= before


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
