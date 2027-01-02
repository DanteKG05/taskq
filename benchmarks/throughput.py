"""Measure how fast jobs go through `PostgresBackend`.

    DATABASE_URL=postgresql://... python benchmarks/throughput.py --jobs 2000 --workers 4

Everything happens in scratch schemas (`taskq_bench_*`) of that database,
migrated at the start and dropped at the end, so existing taskq tables are not
touched. The result is one JSON object on stdout:

- `connect`: latency of opening and closing a connection, which every backend
  operation pays (DECISIONS.md D007).
- `enqueue`: one producer thread stores the jobs one at a time.
- `claim`, `ack`: `--workers` threads drain the queue, each claiming a job and
  acking it in a loop. Every job is claimed once and acked once in that loop, so
  both report the same `jobs_per_second` (jobs / drain time); their latencies
  differ. The empty claim that ends each thread is not counted.
- `priority_claim`: the cost of the claim statement itself (no connection), from
  EXPLAIN (ANALYZE, BUFFERS), on a queue whose jobs all have one priority and on
  one whose `--future-jobs` not-yet-due jobs outrank the due ones (D020).
  `search_buffers` are the shared buffers read to find and lock the job (not to
  update it); `execution_ms` is the whole statement. Both are medians.

Exits 1 unless every job ended SUCCEEDED after exactly one claim.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import statistics
import sys
import threading
import time
import uuid
from collections import Counter
from collections.abc import Callable, Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from typing import Any

import psycopg
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from taskq import ClaimLostError, Job, PostgresBackend
from taskq.migrate import migrate

# The statement `claim` runs on a queue without a rate limit, so that what is
# explained is what workers execute.
from taskq.postgres import _CLAIM

QUEUE = "bench"
CONNECT_SAMPLES = 100
# Due jobs in each queue of the priority measurement, and times each claim is explained.
# Their run_at values are all different, as those of retried or scheduled jobs are;
# equal ones would let the index store them far more compactly.
DUE_JOBS = 10
EXPLAIN_REPEATS = 20

_INSERT_BULK = """
    INSERT INTO taskq_jobs (queue, task, priority, run_at)
    SELECT %(queue)s, 'bench', %(priority)s, %(run_at)s + n * interval '1 microsecond'
    FROM generate_series(1, %(count)s) AS n
"""


class BenchmarkError(Exception):
    """The run did not do what it measures, so its numbers mean nothing."""


def run_benchmark(
    database_url: str, *, jobs: int, workers: int, future_jobs: int
) -> dict[str, Any]:
    """Run every measurement and return the result that `main` prints.

    `future_jobs=0` skips the priority measurement. Raises BenchmarkError if a
    job was not claimed exactly once and left SUCCEEDED.
    """
    with _scratch_schema(database_url) as conninfo:
        result: dict[str, Any] = {
            "jobs": jobs,
            "workers": workers,
            "postgres_version": _server_version(conninfo),
            "connect": _percentiles(_time_connects(conninfo)),
            **_measure_throughput(conninfo, jobs, workers),
        }
    if future_jobs:
        # A schema of its own, so the drained jobs above are not in its table.
        with _scratch_schema(database_url) as conninfo:
            result["priority_claim"] = _measure_priority_claim(conninfo, future_jobs)
    return result


def _server_version(conninfo: str) -> str:
    """The server's `server_version`, as reported in the result."""
    with psycopg.connect(conninfo, autocommit=True) as conn:
        row = conn.execute("SHOW server_version").fetchone()
    if row is None:
        raise BenchmarkError("the server did not report its version")
    return str(row[0])


@contextmanager
def _scratch_schema(database_url: str) -> Iterator[str]:
    """Create and migrate a new schema, yield a conninfo that uses it, then drop it."""
    schema = _scratch_name()
    name = sql.Identifier(schema)
    with psycopg.connect(database_url, autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE SCHEMA {}").format(name))
    try:
        # Keep any options the URL already sets; the last search_path wins.
        options = conninfo_to_dict(database_url).get("options") or ""
        conninfo = make_conninfo(database_url, options=f"{options} -c search_path={schema}".strip())
        with psycopg.connect(conninfo) as conn:
            # A pooler can be set to ignore `options`. Everything after this
            # would then go to the application's own tables, so check first.
            row = conn.execute("SELECT current_schema()").fetchone()
            if row is None or row[0] != schema:
                raise BenchmarkError(
                    "the connection ignored search_path; connect to Postgres directly"
                )
            migrate(conn)
        yield conninfo
    finally:
        with psycopg.connect(database_url, autocommit=True) as conn:
            conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(name))


def _scratch_name() -> str:
    return f"taskq_bench_{uuid.uuid4().hex[:12]}"


def _time_connects(conninfo: str) -> list[float]:
    """Seconds taken by each of CONNECT_SAMPLES connect-and-close round trips."""
    samples = []
    for _ in range(CONNECT_SAMPLES):
        started = time.perf_counter()
        psycopg.connect(conninfo, autocommit=True).close()
        samples.append(time.perf_counter() - started)
    return samples


def _measure_throughput(conninfo: str, jobs: int, workers: int) -> dict[str, Any]:
    """Enqueue `jobs`, drain them with `workers` threads, and check the outcome."""
    backend = PostgresBackend(conninfo)

    enqueued: list[uuid.UUID] = []
    enqueue_times: list[float] = []
    enqueue_started = time.perf_counter()
    for _ in range(jobs):
        job = Job(task="bench", queue=QUEUE)
        started = time.perf_counter()
        backend.enqueue(job)
        enqueue_times.append(time.perf_counter() - started)
        enqueued.append(job.id)
    enqueue_seconds = time.perf_counter() - enqueue_started

    # Autovacuum may not have looked at a table this new; without statistics
    # the planner can choose a plan that a long-running queue would not get.
    with psycopg.connect(conninfo, autocommit=True) as conn:
        conn.execute("ANALYZE taskq_jobs")

    drain_seconds, attempts = _drain(backend, workers)
    claimed = [job_id for job_id, _, _ in attempts]
    claim_times = [claim for _, claim, _ in attempts]
    ack_times = [ack for _, _, ack in attempts]

    _verify(conninfo, enqueued, claimed)

    def summary(seconds: float, samples: list[float]) -> dict[str, float]:
        return {"jobs_per_second": round(jobs / seconds, 1), **_percentiles(samples)}

    return {
        "enqueue": summary(enqueue_seconds, enqueue_times),
        "claim": summary(drain_seconds, claim_times),
        "ack": summary(drain_seconds, ack_times),
    }


def _drain(
    backend: PostgresBackend, workers: int
) -> tuple[float, list[tuple[uuid.UUID, float, float]]]:
    """Claim and ack from `workers` threads until a claim finds nothing.

    Returns the seconds from the moment every thread was ready until the last
    ack, and (job id, claim seconds, ack seconds) for each job.
    """
    started_at = 0.0
    stop = threading.Event()

    def start_clock() -> None:
        nonlocal started_at
        started_at = time.perf_counter()

    ready = threading.Barrier(workers, action=start_clock, timeout=60)

    def work() -> tuple[float, list[tuple[uuid.UUID, float, float]]]:
        attempts: list[tuple[uuid.UUID, float, float]] = []
        finished_at = 0.0
        ready.wait()
        try:
            while not stop.is_set():
                before = time.perf_counter()
                job = backend.claim(QUEUE)
                claimed_at = time.perf_counter()
                # None: every job left is being claimed by another thread, or none is.
                if job is None:
                    break
                backend.ack(job)
                finished_at = time.perf_counter()
                attempts.append((job.id, claimed_at - before, finished_at - claimed_at))
        except BaseException:
            # Stop the others here: the caller may still be waiting on another thread.
            stop.set()
            raise
        return finished_at, attempts

    with ThreadPoolExecutor(max_workers=workers) as pool:
        try:
            results = [future.result() for future in [pool.submit(work) for _ in range(workers)]]
        finally:
            # Ctrl-C arrives here, in the waiting thread.
            stop.set()

    finished_at = max(finished for finished, _ in results)
    return finished_at - started_at, [attempt for _, attempts in results for attempt in attempts]


def _verify(conninfo: str, enqueued: list[uuid.UUID], claimed: list[uuid.UUID]) -> None:
    """Raise BenchmarkError unless each enqueued job was claimed once and SUCCEEDED."""
    if Counter(claimed) != Counter(enqueued):
        raise BenchmarkError(
            f"enqueued {len(enqueued)} jobs but made {len(claimed)} claims"
            f" of {len(set(claimed))} distinct jobs"
        )
    with psycopg.connect(conninfo, autocommit=True) as conn:
        rows = conn.execute("SELECT id, status, attempts FROM taskq_jobs").fetchall()
    # attempts counts the claims the database saw, whatever the threads recorded.
    done = {job_id for job_id, status, attempts in rows if (status, attempts) == ("succeeded", 1)}
    if len(rows) != len(enqueued) or done != set(enqueued):
        raise BenchmarkError(
            f"{len(done)} of {len(enqueued)} jobs ended succeeded after one attempt"
            f" ({len(rows)} rows)"
        )


def _measure_priority_claim(conninfo: str, future_jobs: int) -> dict[str, Any]:
    """Explain a claim with and without higher-priority future jobs ahead of the due ones.

    Both queues hold `future_jobs` jobs due tomorrow and DUE_JOBS due jobs of
    priority 0. Only the future jobs' priority differs: 0, or 10.
    """
    now = datetime.now(UTC)
    # Result key: (queue, the future jobs' priority). The queue names are equally
    # long, because the name is part of every entry in the claim index.
    shapes = {"one_priority": ("flat", 0), "behind_higher_priority": ("skew", 10)}
    with psycopg.connect(conninfo, autocommit=True, prepare_threshold=None) as conn:
        for queue, future_priority in shapes.values():
            for count, priority, run_at in (
                (future_jobs, future_priority, now + timedelta(days=1)),
                (DUE_JOBS, 0, now - timedelta(minutes=1)),
            ):
                params = {"queue": queue, "count": count, "priority": priority, "run_at": run_at}
                conn.execute(_INSERT_BULK, params)
        conn.execute("VACUUM ANALYZE taskq_jobs")
        return {
            "future_jobs": future_jobs,
            "due_jobs": DUE_JOBS,
            **{key: _explain_claim(conn, queue) for key, (queue, _) in shapes.items()},
        }


def _explain_claim(conn: psycopg.Connection[Any], queue: str) -> dict[str, float]:
    """Median search buffers and execution time of one claim on `queue`."""
    buffers: list[int] = []
    milliseconds: list[float] = []
    for _ in range(EXPLAIN_REPEATS):
        now = datetime.now(UTC)
        params = {
            "queue": queue,
            "now": now,
            "claim_id": uuid.uuid4(),
            "locked_until": now + timedelta(minutes=5),
        }
        # ANALYZE really claims the job; rolling back leaves it for the next repeat.
        with conn.transaction(force_rollback=True):
            row = conn.execute(
                "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + _CLAIM, params
            ).fetchone()
        assert row is not None
        explained = row[0][0]
        plan = explained["Plan"]
        if plan["Actual Rows"] != 1:
            raise BenchmarkError(f"the explained claim on {queue!r} found no job")
        # The subquery that picks the job is the statement's InitPlan (D009).
        search = next(n for n in plan["Plans"] if n["Parent Relationship"] == "InitPlan")
        buffers.append(search["Shared Hit Blocks"] + search["Shared Read Blocks"])
        milliseconds.append(explained["Execution Time"])
    return {
        "search_buffers": statistics.median(buffers),
        "execution_ms": round(statistics.median(milliseconds), 3),
    }


def _percentiles(seconds: Sequence[float]) -> dict[str, float]:
    """p50, p95 and p99 of `seconds` in milliseconds, by the nearest-rank method."""
    ordered = sorted(seconds)
    return {
        f"p{p}_ms": round(ordered[math.ceil(p * len(ordered) / 100) - 1] * 1000, 3)
        for p in (50, 95, 99)
    }


def _at_least(minimum: int) -> Callable[[str], int]:
    def parse(text: str) -> int:
        value = int(text)
        if value < minimum:
            raise argparse.ArgumentTypeError(f"must be at least {minimum}")
        return value

    parse.__name__ = "int"  # argparse names the type in "invalid int value"
    return parse


def main(argv: Sequence[str] | None = None) -> int:
    """Run the benchmark on `DATABASE_URL`; 0 on success, 1 on failure, 2 on usage errors."""
    parser = argparse.ArgumentParser(description="Measure PostgresBackend throughput.")
    parser.add_argument("--jobs", type=_at_least(1), default=2000, help="default: %(default)s")
    parser.add_argument("--workers", type=_at_least(1), default=4, help="default: %(default)s")
    parser.add_argument(
        "--future-jobs",
        type=_at_least(0),
        default=200_000,
        help="not-yet-due jobs in each queue of the priority measurement;"
        " 0 skips it (default: %(default)s)",
    )
    args = parser.parse_args(argv)
    url = os.environ.get("DATABASE_URL", "").strip()
    if not url:
        print("DATABASE_URL is not set", file=sys.stderr)
        return 2
    try:
        result = run_benchmark(
            url, jobs=args.jobs, workers=args.workers, future_jobs=args.future_jobs
        )
    except (BenchmarkError, ClaimLostError, psycopg.Error) as exc:
        print(f"benchmark failed: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
