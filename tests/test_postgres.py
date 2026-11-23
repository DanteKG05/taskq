"""PostgresBackend behavior beyond the shared contract tests in test_backend.py.

Transactional enqueue: a job enqueued on the caller's connection commits or
rolls back together with the caller's other writes (DECISIONS.md D001, D007).
Claim: rows locked by other sessions are skipped, not waited on, and the claim
query is served by the partial claim index without a sort (D006, D009).
Ack/fail: a call that waits on a concurrent update re-checks the job's status
afterwards and does not overwrite it (D010).
Reap: skips rows other sessions are finishing instead of waiting, does not
deadlock with a concurrent reap, uses the partial reap index, and logs each
reaped job (D013).
"""

from __future__ import annotations

import logging
import threading
import time
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta, timezone
from typing import Any

import psycopg
import pytest
from psycopg import errors
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from psycopg.pq import TransactionStatus

from taskq import ClaimLostError, Job, JobStatus, PostgresBackend
from taskq.backend import CLAIM_EXPIRED_ERROR
from taskq.postgres import _CLAIM, _REAP


class Boom(Exception):
    pass


def _with_options(conninfo: str, extra: str) -> str:
    """`conninfo` with extra server `-c` options, keeping the test schema's search_path."""
    options = conninfo_to_dict(conninfo).get("options", "")
    return make_conninfo(conninfo, options=f"{options} {extra}")


def test_job_enqueued_in_rolled_back_transaction_does_not_exist(
    postgres_backend: PostgresBackend, jobs_conninfo: str
) -> None:
    job = Job(task="send_receipt")
    with psycopg.connect(jobs_conninfo) as conn:
        conn.execute("CREATE TEMP TABLE orders (id int)")
        conn.commit()
        with pytest.raises(Boom), conn.transaction():
            conn.execute("INSERT INTO orders VALUES (1)")
            postgres_backend.enqueue(job, conn=conn)
            raise Boom
        orders = conn.execute("SELECT count(*) FROM orders").fetchone()
    # Both the business row and the job were rolled back together.
    assert orders == (0,)
    assert postgres_backend.get(job.id) is None


def test_job_enqueued_in_caller_transaction_is_visible_only_after_commit(
    postgres_backend: PostgresBackend, jobs_conninfo: str
) -> None:
    job = Job(task="send_receipt")
    with psycopg.connect(jobs_conninfo) as conn:
        postgres_backend.enqueue(job, conn=conn)
        # enqueue left the caller's transaction open, uncommitted...
        assert conn.info.transaction_status == TransactionStatus.INTRANS
        # ...so other connections (here, get()'s own) cannot see the job yet.
        assert postgres_backend.get(job.id) is None
        conn.commit()
    assert postgres_backend.get(job.id) == job


def test_enqueue_without_conn_commits(
    postgres_backend: PostgresBackend, jobs_conninfo: str
) -> None:
    job = postgres_backend.enqueue(Job(task="t"))
    with psycopg.connect(jobs_conninfo) as conn:
        row = conn.execute(
            "SELECT task, status FROM taskq_jobs WHERE id = %s", (job.id,)
        ).fetchone()
    assert row == ("t", "queued")


def test_enqueue_duplicate_id_raises(postgres_backend: PostgresBackend) -> None:
    job = postgres_backend.enqueue(Job(task="t"))
    with pytest.raises(errors.UniqueViolation):
        postgres_backend.enqueue(Job(task="other", id=job.id))
    stored = postgres_backend.get(job.id)
    assert stored is not None and stored.task == "t"


def test_duplicate_in_caller_transaction_can_be_recovered_with_a_savepoint(
    postgres_backend: PostgresBackend, jobs_conninfo: str
) -> None:
    existing = postgres_backend.enqueue(Job(task="t"))
    fresh = Job(task="fresh")
    with psycopg.connect(jobs_conninfo) as conn:
        conn.execute("CREATE TEMP TABLE orders (id int)")
        conn.execute("INSERT INTO orders VALUES (1)")  # the caller's transaction is open
        with pytest.raises(errors.UniqueViolation), conn.transaction():  # a savepoint
            postgres_backend.enqueue(Job(task="dup", id=existing.id), conn=conn)
        # Only the savepoint was rolled back: the order row survives and the
        # transaction can go on and commit.
        postgres_backend.enqueue(fresh, conn=conn)
        conn.commit()
        orders = conn.execute("SELECT count(*) FROM orders").fetchone()
    assert orders == (1,)
    assert postgres_backend.get(fresh.id) == fresh


# postgres_backend is unused, but its teardown empties taskq_jobs afterwards.
@pytest.mark.usefixtures("postgres_backend")
def test_get_returns_utc_whatever_the_session_timezone(jobs_conninfo: str) -> None:
    tokyo = PostgresBackend(_with_options(jobs_conninfo, "-c TimeZone=Asia/Tokyo"))
    run_at = datetime(2030, 1, 1, 12, tzinfo=timezone(timedelta(hours=2)))
    job = tokyo.enqueue(Job(task="t", run_at=run_at))

    stored = tokyo.get(job.id)
    assert stored is not None
    assert stored.run_at == run_at
    assert stored.run_at.tzinfo is UTC
    assert stored.created_at.tzinfo is UTC


def test_one_backend_can_be_shared_by_threads(postgres_backend: PostgresBackend) -> None:
    # Each operation uses its own connection, so concurrent calls on one
    # instance do not interleave on a shared connection.
    per_thread = 25
    jobs: list[list[Job]] = [[Job(task=f"t{i}-{j}") for j in range(per_thread)] for i in range(8)]
    errors_seen: list[BaseException] = []
    start = threading.Barrier(len(jobs))

    def enqueue_all(batch: list[Job]) -> None:
        try:
            start.wait()
            for job in batch:
                postgres_backend.enqueue(job)
        except BaseException as exc:
            errors_seen.append(exc)

    threads = [threading.Thread(target=enqueue_all, args=(batch,)) for batch in jobs]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert errors_seen == []
    for batch in jobs:
        for job in batch:
            assert postgres_backend.get(job.id) == job


# --- claim -------------------------------------------------------------------


def test_claim_skips_a_job_locked_by_another_transaction(
    postgres_backend: PostgresBackend, jobs_conninfo: str
) -> None:
    t0 = datetime(2030, 1, 1, tzinfo=UTC)
    first = postgres_backend.enqueue(Job(task="first", run_at=t0))
    second = postgres_backend.enqueue(Job(task="second", run_at=t0 + timedelta(seconds=1)))
    # lock_timeout: if claim ever waited on the lock instead of skipping the
    # row, this test would fail with LockNotAvailable instead of hanging.
    impatient = PostgresBackend(_with_options(jobs_conninfo, "-c lock_timeout=2s"))

    with psycopg.connect(jobs_conninfo) as other:
        # Another session (e.g. a worker mid-claim) holds a row lock on the oldest job.
        other.execute("SELECT 1 FROM taskq_jobs WHERE id = %s FOR UPDATE", (first.id,))
        claimed = impatient.claim(now=t0 + timedelta(seconds=2))
        assert claimed is not None and claimed.id == second.id
        assert impatient.claim(now=t0 + timedelta(seconds=2)) is None
        other.rollback()

    # Once the lock is released the skipped job is claimable again.
    claimed = impatient.claim(now=t0 + timedelta(seconds=2))
    assert claimed is not None and claimed.id == first.id


def test_claim_returns_utc_whatever_the_session_timezone(
    postgres_backend: PostgresBackend, jobs_conninfo: str
) -> None:
    tokyo = PostgresBackend(_with_options(jobs_conninfo, "-c TimeZone=Asia/Tokyo"))
    run_at = datetime(2030, 1, 1, 12, tzinfo=timezone(timedelta(hours=2)))
    job = postgres_backend.enqueue(Job(task="t", run_at=run_at))

    # run_at is 10:00Z. The session TimeZone must not shift that boundary.
    assert tokyo.claim(now=datetime(2030, 1, 1, 9, 59, 59, tzinfo=UTC)) is None
    claimed = tokyo.claim(
        now=datetime(2030, 1, 1, 10, tzinfo=UTC), visibility_timeout=timedelta(minutes=1)
    )
    assert claimed is not None and claimed.id == job.id
    assert claimed.run_at == run_at
    assert claimed.run_at.tzinfo is UTC
    assert claimed.locked_until == datetime(2030, 1, 1, 10, 1, tzinfo=UTC)
    assert claimed.locked_until.tzinfo is UTC


def _plan_nodes(node: dict[str, Any]) -> Iterator[dict[str, Any]]:
    yield node
    for child in node.get("Plans", []):
        yield from _plan_nodes(child)


def _explain(conninfo: str, query: str, params: dict[str, Any]) -> list[dict[str, Any]]:
    """The nodes of `query`'s plan. enable_seqscan=off stops the planner from
    preferring a seq scan just because the test table is tiny; it still
    chooses among the indexes."""
    with psycopg.connect(conninfo) as conn:
        conn.execute("SET LOCAL enable_seqscan = off")
        row = conn.execute("EXPLAIN (FORMAT JSON) " + query, params).fetchone()
        conn.rollback()
    assert row is not None
    plan = row[0]  # psycopg already decodes the json result
    assert isinstance(plan, list)
    return list(_plan_nodes(plan[0]["Plan"]))


@pytest.mark.usefixtures("postgres_backend")  # empties taskq_jobs afterwards
def test_claim_query_uses_the_claim_index_without_sorting(jobs_conninfo: str) -> None:
    # The claim index (D006) is only useful if Postgres can read the oldest due
    # job straight off it: an index scan on taskq_jobs_claim_idx and no Sort.
    t0 = datetime(2030, 1, 1, tzinfo=UTC)
    params = {"queue": "default", "now": t0, "claim_id": uuid.uuid4(), "locked_until": t0}
    nodes = _explain(jobs_conninfo, _CLAIM, params)
    node_types = [n["Node Type"] for n in nodes]
    assert "Sort" not in node_types and "Incremental Sort" not in node_types, node_types
    assert any(n.get("Index Name") == "taskq_jobs_claim_idx" for n in nodes), nodes


def test_claim_sets_updated_at(postgres_backend: PostgresBackend, jobs_conninfo: str) -> None:
    job = postgres_backend.enqueue(Job(task="t"))
    long_ago = datetime(2000, 1, 1, tzinfo=UTC)
    with psycopg.connect(jobs_conninfo, autocommit=True) as conn:
        # Pin updated_at far in the past so the check does not depend on the
        # database clock moving between the enqueue and the claim.
        conn.execute("UPDATE taskq_jobs SET updated_at = %s WHERE id = %s", (long_ago, job.id))
        assert postgres_backend.claim() is not None
        row = conn.execute("SELECT updated_at FROM taskq_jobs WHERE id = %s", (job.id,)).fetchone()
    # D006: updated_at is maintained by the backend's UPDATEs, not a trigger.
    assert row is not None and row[0] > long_ago


# --- ack / fail ----------------------------------------------------------------


def _wait_until_blocked_on_a_lock(conninfo: str, application_name: str) -> None:
    """Return once a session named `application_name` is waiting on a lock."""
    deadline = time.monotonic() + 10
    with psycopg.connect(conninfo, autocommit=True) as conn:
        while time.monotonic() < deadline:
            row = conn.execute(
                "SELECT 1 FROM pg_stat_activity"
                " WHERE application_name = %s AND wait_event_type = 'Lock'",
                (application_name,),
            ).fetchone()
            if row is not None:
                return
            time.sleep(0.01)
    raise AssertionError(f"{application_name} never blocked on a lock")


@pytest.mark.parametrize("op", ["ack", "fail"])
def test_ack_or_fail_that_loses_a_race_does_not_overwrite_the_winner(
    postgres_backend: PostgresBackend, jobs_conninfo: str, op: str
) -> None:
    # Deterministic version of the contract race test: another session has
    # already locked the running job and is about to requeue it (as a
    # concurrent fail() would). Our call must wait for that transaction, then
    # see the job is no longer running, rather than finishing it anyway.
    job = postgres_backend.enqueue(Job(task="t", max_attempts=3))
    claimed = postgres_backend.claim()
    assert claimed is not None
    name = f"taskq-race-{op}"
    # lock_timeout: a regression that waits forever fails instead of hanging.
    loser = PostgresBackend(
        make_conninfo(_with_options(jobs_conninfo, "-c lock_timeout=10s"), application_name=name)
    )
    outcome: list[BaseException | None] = []

    def finish() -> None:
        try:
            if op == "ack":
                loser.ack(claimed)
            else:
                loser.fail(claimed, "late", retry_at=datetime(2100, 1, 1, tzinfo=UTC))
            outcome.append(None)
        except BaseException as exc:
            outcome.append(exc)

    with psycopg.connect(jobs_conninfo) as winner:
        winner.execute(
            "UPDATE taskq_jobs SET status = 'queued', last_error = 'first' WHERE id = %s",
            (job.id,),
        )
        thread = threading.Thread(target=finish)
        thread.start()
        _wait_until_blocked_on_a_lock(jobs_conninfo, name)
        winner.commit()
    thread.join(timeout=30)

    assert len(outcome) == 1 and isinstance(outcome[0], ClaimLostError), outcome
    stored = postgres_backend.get(job.id)
    assert stored is not None
    assert (stored.status, stored.last_error) == (JobStatus.QUEUED, "first")
    # The losing fail() did not move run_at to its retry_at either.
    assert stored.run_at == job.run_at


def test_ack_and_fail_set_updated_at(postgres_backend: PostgresBackend, jobs_conninfo: str) -> None:
    t0 = datetime(2030, 1, 1, tzinfo=UTC)
    for task in ("ack", "fail", "reap"):
        postgres_backend.enqueue(Job(task=task, run_at=t0))
    long_ago = datetime(2000, 1, 1, tzinfo=UTC)
    claimed = {}
    for _ in range(3):
        job = postgres_backend.claim(now=t0, visibility_timeout=timedelta(seconds=1))
        assert job is not None
        claimed[job.task] = job
    with psycopg.connect(jobs_conninfo, autocommit=True) as conn:
        conn.execute("UPDATE taskq_jobs SET updated_at = %s", (long_ago,))
        postgres_backend.ack(claimed["ack"])
        postgres_backend.fail(claimed["fail"], "boom")
        assert postgres_backend.reap(now=t0 + timedelta(minutes=1)) == 1
        rows = conn.execute("SELECT updated_at FROM taskq_jobs").fetchall()
    assert len(rows) == 3 and all(row[0] > long_ago for row in rows)


# --- reap ------------------------------------------------------------------------


@pytest.mark.parametrize("ack_commits", [True, False])
def test_reap_skips_a_job_being_finished_instead_of_waiting(
    postgres_backend: PostgresBackend, jobs_conninfo: str, ack_commits: bool
) -> None:
    # Another session holds the row of an expired claim, as a slow worker's
    # ack in flight would. The reap must neither wait for it (lock_timeout
    # turns waiting into a failure, not a hang) nor overwrite it. If the ack
    # goes through, the job stays SUCCEEDED; if it does not, the next reap
    # takes the job.
    t0 = datetime(2030, 1, 1, tzinfo=UTC)
    job = postgres_backend.enqueue(Job(task="t", run_at=t0))
    assert postgres_backend.claim(now=t0, visibility_timeout=timedelta(seconds=1)) is not None
    impatient = PostgresBackend(_with_options(jobs_conninfo, "-c lock_timeout=2s"))
    later = t0 + timedelta(hours=1)

    with psycopg.connect(jobs_conninfo) as worker:
        worker.execute(
            "UPDATE taskq_jobs SET status = 'succeeded', claim_id = NULL, locked_until = NULL"
            " WHERE id = %s",
            (job.id,),
        )
        assert impatient.reap(now=later) == 0
        if ack_commits:
            worker.commit()
        else:
            worker.rollback()

    stored = postgres_backend.get(job.id)
    assert stored is not None
    if ack_commits:
        assert impatient.reap(now=later) == 0
        assert (stored.status, stored.last_error) == (JobStatus.SUCCEEDED, None)
    else:
        assert stored.status is JobStatus.RUNNING
        assert impatient.reap(now=later) == 1


def _reap_from_threads(backend: PostgresBackend, now: datetime, n_threads: int) -> list[int]:
    """Run `n_threads` reaps at once; return their counts."""
    counts: list[int] = []
    failures: list[BaseException] = []
    start = threading.Barrier(n_threads, timeout=30)

    def reap() -> None:
        try:
            start.wait()
            counts.append(backend.reap(now=now))
        except BaseException as exc:
            failures.append(exc)

    threads = [threading.Thread(target=reap) for _ in range(n_threads)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    if failures:
        raise failures[0]
    return counts


def test_concurrent_reaps_do_not_deadlock(postgres_backend: PostgresBackend) -> None:
    # Each reap updates many rows. Without SKIP LOCKED, two reaps lock them in
    # different orders and Postgres aborts one with DeadlockDetected; with it,
    # each expired claim is reaped by exactly one of them.
    t0 = datetime(2030, 1, 1, tzinfo=UTC)
    n = 200
    for i in range(n):
        postgres_backend.enqueue(Job(task=f"t{i}", run_at=t0, max_attempts=100))
    for _ in range(5):
        while postgres_backend.claim(now=t0, visibility_timeout=timedelta(seconds=1)):
            pass
        counts = _reap_from_threads(postgres_backend, t0 + timedelta(hours=1), n_threads=4)
        # Rows a reap skipped were taken by another one: none is left over.
        assert sum(counts) == n


@pytest.mark.usefixtures("postgres_backend")  # empties taskq_jobs afterwards
def test_reap_query_uses_the_reap_index(jobs_conninfo: str) -> None:
    params = {"now": datetime(2030, 1, 1, tzinfo=UTC), "error": CLAIM_EXPIRED_ERROR}
    nodes = _explain(jobs_conninfo, _REAP, params)
    assert any(n.get("Index Name") == "taskq_jobs_reap_idx" for n in nodes), nodes


def test_reap_logs_each_reaped_job(
    postgres_backend: PostgresBackend, caplog: pytest.LogCaptureFixture
) -> None:
    t0 = datetime(2030, 1, 1, tzinfo=UTC)
    job = postgres_backend.enqueue(Job(task="slow", queue="q", run_at=t0, max_attempts=2))
    assert postgres_backend.claim("q", now=t0, visibility_timeout=timedelta(seconds=1))
    with caplog.at_level(logging.WARNING, logger="taskq.postgres"):
        assert postgres_backend.reap(now=t0 + timedelta(minutes=1)) == 1
    [record] = caplog.records
    fields = {k: getattr(record, k) for k in ("job_id", "queue", "task", "attempt", "status")}
    assert fields == {
        "job_id": str(job.id),
        "queue": "q",
        "task": "slow",
        "attempt": 1,
        "status": "queued",
    }
