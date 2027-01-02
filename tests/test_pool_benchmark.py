"""benchmarks/pool_throughput.py, run small, so it cannot rot unnoticed."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
from pathlib import Path
from typing import Any

import pool_throughput
import psycopg
import pytest
from pg_env import existing_schemas

from taskq import ClaimResult, Job, PostgresBackend, WorkerPool

SCRIPT = Path(__file__).parent.parent / "benchmarks" / "pool_throughput.py"


def _live_taskq_threads() -> list[str]:
    return [t.name for t in threading.enumerate() if t.name.startswith("taskq-") and t.is_alive()]


def test_run_benchmark_reports_the_pool_next_to_the_raw_loop(
    database_url: str, created_schemas: list[str]
) -> None:
    result = pool_throughput.run_benchmark(database_url, jobs=30, workers=3)

    assert (result["jobs"], result["workers"]) == (30, 3)
    assert result["postgres_version"]
    raw = result["raw_loop"]
    for figures in (result, raw):
        assert figures["drain_seconds"] > 0
        assert figures["jobs_per_second"] > 0
    assert result["relative_to_raw_loop"] == pytest.approx(
        result["jobs_per_second"] / raw["jobs_per_second"], abs=0.01
    )
    # One scratch schema for each run, both dropped, and the pool stopped by its stop().
    assert len(created_schemas) == 2
    assert existing_schemas(database_url, created_schemas) == []
    assert _live_taskq_threads() == []


def test_script_prints_one_json_object(database_url: str) -> None:
    done = subprocess.run(
        [sys.executable, str(SCRIPT), "--jobs", "6", "--workers", "2"],
        env={**os.environ, "DATABASE_URL": database_url},
        capture_output=True,
        text=True,
        timeout=120,
    )

    assert done.returncode == 0, done.stderr
    result = json.loads(done.stdout)
    assert result["jobs"] == 6
    assert set(result) == {
        "jobs",
        "workers",
        "postgres_version",
        "drain_seconds",
        "jobs_per_second",
        "raw_loop",
        "relative_to_raw_loop",
    }


real_ack = PostgresBackend.ack


def _ack_that_does_nothing_in_the_pool(backend: PostgresBackend, job: Job) -> None:
    # The raw loop's threads are not the pool's, so only the pool run is sabotaged.
    # The pool names its worker threads "taskq-worker-N" (WorkerPool.run).
    if not threading.current_thread().name.startswith("taskq-worker"):
        real_ack(backend, job)


def test_main_fails_and_cleans_up_when_the_pool_leaves_jobs_unfinished(
    database_url: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    created_schemas: list[str],
) -> None:
    monkeypatch.setenv("DATABASE_URL", database_url)
    monkeypatch.setattr(PostgresBackend, "ack", _ack_that_does_nothing_in_the_pool)

    assert pool_throughput.main(["--jobs", "5", "--workers", "2"]) == 1

    out, err = capsys.readouterr()
    assert out == ""
    assert "0 of 5 jobs ended succeeded" in err
    assert len(created_schemas) == 2
    assert existing_schemas(database_url, created_schemas) == []
    assert _live_taskq_threads() == []


def test_a_pool_that_dies_fails_the_run_instead_of_hanging(
    database_url: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    created_schemas: list[str],
) -> None:
    real_claim = PostgresBackend.claim_or_next_token

    def claim(backend: PostgresBackend, *args: Any, **kwargs: Any) -> ClaimResult:
        # A worker claims through claim_or_next_token (D028); the raw loop calls claim.
        if threading.current_thread().name.startswith("taskq-worker"):
            raise psycopg.OperationalError("connection lost")
        return real_claim(backend, *args, **kwargs)

    monkeypatch.setenv("DATABASE_URL", database_url)
    monkeypatch.setattr(PostgresBackend, "claim_or_next_token", claim)

    assert pool_throughput.main(["--jobs", "5", "--workers", "2"]) == 1

    assert "connection lost" in capsys.readouterr().err
    assert existing_schemas(database_url, created_schemas) == []
    assert _live_taskq_threads() == []


def test_a_pool_that_gives_up_on_running_jobs_fails_the_run(
    database_url: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    created_schemas: list[str],
) -> None:
    # run() returns False when jobs were still running at its shutdown timeout.
    monkeypatch.setenv("DATABASE_URL", database_url)
    monkeypatch.setattr(WorkerPool, "run", lambda self: False)

    assert pool_throughput.main(["--jobs", "5", "--workers", "2"]) == 1

    assert "shutdown timeout" in capsys.readouterr().err
    assert existing_schemas(database_url, created_schemas) == []


def test_main_needs_a_database_url(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.delenv("DATABASE_URL", raising=False)

    assert pool_throughput.main([]) == 2
    assert "DATABASE_URL is not set" in capsys.readouterr().err


@pytest.mark.parametrize("option", ["--jobs=0", "--workers=0", "--jobs=x", "--workers=-1"])
def test_main_rejects_bad_counts(option: str) -> None:
    with pytest.raises(SystemExit) as exit_info:
        pool_throughput.main([option])

    assert exit_info.value.code == 2
