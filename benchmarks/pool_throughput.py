"""Measure how fast a `WorkerPool` finishes jobs whose handler does nothing.

    DATABASE_URL=postgresql://... python benchmarks/pool_throughput.py --jobs 3000 --workers 4

`throughput.py` drives `PostgresBackend` from bare threads that claim and ack in a loop.
This script runs the same jobs through what `python -m taskq worker` runs: a
`WorkerPool` with a no-op handler, so the difference between the two figures is
the worker layer (handler dispatch, the claim heartbeat, ack/fail, the observer)
and the pool's reaper thread. Each run uses a scratch schema (`taskq_bench_*`,
created and dropped like `throughput.py`'s) and the same jobs, thread count and
`throughput._drain` loop for the raw figure. The result is one JSON object:

- `jobs`, `workers`, `postgres_version`.
- `drain_seconds`, `jobs_per_second`: the pool, from just before `run()` starts its
  threads to the attempt report of the last job.
- `raw_loop`: the same two numbers for `workers` threads that claim and ack in a loop.
- `relative_to_raw_loop`: the pool's jobs per second divided by the raw loop's.

The pool is stopped by its own `stop()` once every job has been reported. Exits 1
unless every job succeeded after exactly one claim, in both runs. See D051.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import threading
import time
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import psycopg
import throughput
from throughput import BenchmarkError

from taskq import AttemptResult, ClaimLostError, Job, PostgresBackend, TaskRegistry, WorkerPool


def run_benchmark(database_url: str, *, jobs: int, workers: int) -> dict[str, Any]:
    """Drain `jobs` jobs with a raw claim-and-ack loop and with a `WorkerPool`.

    Each gets its own scratch schema, so the second does not start with the first's
    finished rows in its table. Raises BenchmarkError if a job was not claimed
    exactly once and left SUCCEEDED, or if the pool did not stop cleanly.
    """
    # The raw loop goes first. Each run starts on a fresh schema and a new connection
    # per operation (D007), so neither one inherits the other's table or caches.
    with throughput._scratch_schema(database_url) as conninfo:
        version = throughput._server_version(conninfo)
        raw_seconds = _drain_raw_loop(conninfo, jobs, workers)
    with throughput._scratch_schema(database_url) as conninfo:
        pool_seconds = _drain_pool(conninfo, jobs, workers)
    raw = _figures(jobs, raw_seconds)
    pool = _figures(jobs, pool_seconds)
    return {
        "jobs": jobs,
        "workers": workers,
        "postgres_version": version,
        **pool,
        "raw_loop": raw,
        "relative_to_raw_loop": round(pool["jobs_per_second"] / raw["jobs_per_second"], 2),
    }


def _figures(jobs: int, seconds: float) -> dict[str, float]:
    return {"drain_seconds": round(seconds, 3), "jobs_per_second": round(jobs / seconds, 1)}


def _enqueue_due_jobs(conninfo: str, jobs: int) -> list[uuid.UUID]:
    """Store `jobs` due jobs of the benchmark queue in one statement; return their ids.

    One statement, not `enqueue` in a loop: neither run measures enqueuing, and
    both need the same jobs, so the setup should be fast and identical.
    """
    params = {
        "queue": throughput.QUEUE,
        "count": jobs,
        "priority": 0,
        "run_at": datetime.now(UTC) - timedelta(minutes=1),
    }
    with psycopg.connect(conninfo, autocommit=True) as conn:
        conn.execute(throughput._INSERT_BULK, params)
        # As in throughput.py: a table this new has no statistics yet.
        conn.execute("ANALYZE taskq_jobs")
        return [job_id for (job_id,) in conn.execute("SELECT id FROM taskq_jobs")]


def _drain_raw_loop(conninfo: str, jobs: int, workers: int) -> float:
    """Seconds for `workers` bare threads to claim and ack `jobs` jobs (throughput.py's loop)."""
    enqueued = _enqueue_due_jobs(conninfo, jobs)
    seconds, attempts = throughput._drain(PostgresBackend(conninfo), workers)
    throughput._verify(conninfo, enqueued, [job_id for job_id, _, _ in attempts])
    return seconds


class _Reports:
    """The pool's observer: records each reported attempt and wakes the waiter after the last."""

    def __init__(self, expected: int) -> None:
        self._expected = expected
        self._lock = threading.Lock()
        self.claimed: list[uuid.UUID] = []
        self.finished_at = 0.0
        self.drained = threading.Event()

    def __call__(self, attempt: AttemptResult) -> None:
        # Called from every worker thread, after the job was acked or failed.
        with self._lock:
            self.claimed.append(attempt.job_id)
            if len(self.claimed) == self._expected:
                self.finished_at = time.perf_counter()
                self.drained.set()


@dataclass
class _PoolRun:
    """How `WorkerPool.run()` ended, for the thread that waited for it."""

    stopped_cleanly: bool = False
    error: BaseException | None = None


def _no_op(job: Job) -> None:
    pass


def _drain_pool(conninfo: str, jobs: int, workers: int) -> float:
    """Seconds for a `WorkerPool` with `workers` workers to finish `jobs` no-op jobs."""
    enqueued = _enqueue_due_jobs(conninfo, jobs)
    registry = TaskRegistry()
    registry.register("bench", _no_op)
    reports = _Reports(jobs)
    pool = WorkerPool(
        PostgresBackend(conninfo),
        registry,
        queue=throughput.QUEUE,
        workers=workers,
        observer=reports,
    )
    outcome = _PoolRun()

    def run_pool() -> None:
        try:
            outcome.stopped_cleanly = pool.run()
        except BaseException as exc:
            outcome.error = exc
        finally:
            # If the pool died, `drained` must not be waited on for ever.
            reports.drained.set()

    thread = threading.Thread(target=run_pool, name="bench-pool", daemon=True)
    started = time.perf_counter()
    thread.start()
    try:
        reports.drained.wait()
    finally:
        # The pool's own shutdown, also on Ctrl-C in the waiting thread.
        pool.stop()
        thread.join()
    if outcome.error is not None:
        raise outcome.error
    if not outcome.stopped_cleanly:
        raise BenchmarkError("the pool was still running jobs when its shutdown timeout ended")
    throughput._verify(conninfo, enqueued, reports.claimed)
    return reports.finished_at - started


def main(argv: Sequence[str] | None = None) -> int:
    """Run the benchmark on `DATABASE_URL`; 0 on success, 1 on failure, 2 on usage errors."""
    parser = argparse.ArgumentParser(description="Measure WorkerPool throughput with no-op jobs.")
    parser.add_argument(
        "--jobs", type=throughput._at_least(1), default=2000, help="default: %(default)s"
    )
    parser.add_argument(
        "--workers", type=throughput._at_least(1), default=4, help="default: %(default)s"
    )
    args = parser.parse_args(argv)
    url = os.environ.get("DATABASE_URL", "").strip()
    if not url:
        print("DATABASE_URL is not set", file=sys.stderr)
        return 2
    try:
        result = run_benchmark(url, jobs=args.jobs, workers=args.workers)
    except (BenchmarkError, ClaimLostError, psycopg.Error) as exc:
        print(f"benchmark failed: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
