"""PostgresBackend behavior beyond the shared contract tests in test_backend.py.

Transactional enqueue: a job enqueued on the caller's connection commits or
rolls back together with the caller's other writes (DECISIONS.md D001, D007).
Idempotency keys: a duplicate key does not abort the caller's transaction, an
enqueue waits for an uncommitted job with the same key and then defers to it
or inserts, and the insert-then-read survives the job being deleted (D014).
Claim: rows locked by other sessions are skipped, not waited on, and the claim
query is served by the partial claim index without a sort (D006, D009).
Ack/fail: a call that waits on a concurrent update re-checks the job's status
afterwards and does not overwrite it (D010).
Reap: skips rows other sessions are finishing instead of waiting, does not
deadlock with a concurrent reap, uses the partial reap index, and logs each
reaped job (D013).
Extending a claim: a call that waits on a concurrent reap re-checks the claim
afterwards, and a reap skips a claim whose extend is in flight (D047).
Dead letters: the dead-job listing is served by the partial dead index without a
sort, and a re-drive is logged (D015).
Long queue names: a row whose queue is longer than `Job` accepts still reads back and
runs (D043).
Rate limits: the bucket table refuses limits RateLimit refuses, claims on a limited
queue wait on the bucket row and other queues do not, and a claim that hands out no
job leaves the bucket's row untouched (D026).
Ping: fails, within a bounded time, for a database that is not there, that does not
exist, that accepts a connection and never answers, or that logs in and then stops
answering; leaves the caller's connection string alone (D050).
"""

from __future__ import annotations

import logging
import os
import resource
import socket
import struct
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

from taskq import ClaimLostError, Job, JobStatus, PostgresBackend, RateLimit, postgres
from taskq.backend import CLAIM_EXPIRED_ERROR
from taskq.job import MAX_QUEUE_LENGTH
from taskq.postgres import (
    _CLAIM,
    _LIST_DEAD,
    _OLDEST_DUE,
    _REAP,
    _REDRIVE_DEAD,
    _claim_limited,
)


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


# A key no job has does not hide a duplicate id (D014): only a used key
# returns the existing job.
_UNUSED_KEYS = pytest.mark.parametrize("key", [None, "unused-key"], ids=["no_key", "unused_key"])


@_UNUSED_KEYS
def test_enqueue_duplicate_id_raises(postgres_backend: PostgresBackend, key: str | None) -> None:
    job = postgres_backend.enqueue(Job(task="t", idempotency_key="k"))
    with pytest.raises(errors.UniqueViolation):
        postgres_backend.enqueue(Job(task="other", id=job.id, idempotency_key=key))
    stored = postgres_backend.get(job.id)
    assert stored is not None and stored.task == "t"


@_UNUSED_KEYS
def test_duplicate_in_caller_transaction_can_be_recovered_with_a_savepoint(
    postgres_backend: PostgresBackend, jobs_conninfo: str, key: str | None
) -> None:
    existing = postgres_backend.enqueue(Job(task="t"))
    fresh = Job(task="fresh")
    with psycopg.connect(jobs_conninfo) as conn:
        conn.execute("CREATE TEMP TABLE orders (id int)")
        conn.execute("INSERT INTO orders VALUES (1)")  # the caller's transaction is open
        with pytest.raises(errors.UniqueViolation), conn.transaction():  # a savepoint
            postgres_backend.enqueue(
                Job(task="dup", id=existing.id, idempotency_key=key), conn=conn
            )
        # Only the savepoint was rolled back: the order row survives and the
        # transaction can go on and commit.
        postgres_backend.enqueue(fresh, conn=conn)
        conn.commit()
        orders = conn.execute("SELECT count(*) FROM orders").fetchone()
    assert orders == (1,)
    assert postgres_backend.get(fresh.id) == fresh


def test_a_used_key_in_the_callers_transaction_returns_its_job_and_keeps_it_open(
    postgres_backend: PostgresBackend, jobs_conninfo: str
) -> None:
    first = Job(task="t", idempotency_key="k")
    fresh = Job(task="fresh")
    with psycopg.connect(jobs_conninfo) as conn:
        assert postgres_backend.enqueue(first, conn=conn) is first
        # The same key again in the same, still uncommitted, transaction: the
        # caller's own row counts, and the conflict is not an error, so the
        # transaction is not aborted and needs no savepoint.
        assert postgres_backend.enqueue(Job(task="t", idempotency_key="k"), conn=conn) == first
        postgres_backend.enqueue(fresh, conn=conn)
        conn.commit()
    assert postgres_backend.get(first.id) == first
    assert postgres_backend.get(fresh.id) == fresh


@pytest.mark.parametrize("first_commits", [True, False])
def test_enqueue_waits_for_an_uncommitted_job_with_the_same_key(
    postgres_backend: PostgresBackend, jobs_conninfo: str, first_commits: bool
) -> None:
    # Another transaction has inserted key "k" and not committed yet. A second
    # enqueue cannot know whether that job will exist, so it must wait: it
    # returns the first job if that commits, and stores its own if it rolls back.
    first, second = Job(task="first", idempotency_key="k"), Job(task="second", idempotency_key="k")
    name = f"taskq-idem-{first_commits}"
    # lock_timeout: a regression that waits forever fails instead of hanging.
    waiter = PostgresBackend(
        make_conninfo(_with_options(jobs_conninfo, "-c lock_timeout=10s"), application_name=name)
    )
    outcome: list[Job | BaseException] = []

    def enqueue_second() -> None:
        try:
            outcome.append(waiter.enqueue(second))
        except BaseException as exc:
            outcome.append(exc)

    with psycopg.connect(jobs_conninfo) as holder:
        postgres_backend.enqueue(first, conn=holder)
        thread = threading.Thread(target=enqueue_second)
        thread.start()
        _wait_until_blocked_on_a_lock(jobs_conninfo, name)
        if first_commits:
            holder.commit()
        else:
            holder.rollback()
    thread.join(timeout=30)

    expected = first if first_commits else second
    assert outcome == [expected]
    assert postgres_backend.get(expected.id) == expected
    other = second if first_commits else first
    assert postgres_backend.get(other.id) is None


def test_a_key_committed_after_a_repeatable_read_snapshot_raises_serialization_failure(
    postgres_backend: PostgresBackend, jobs_conninfo: str
) -> None:
    # The existing job is not visible to the caller's snapshot, so it cannot be
    # returned; Postgres raises instead of letting the INSERT silently do
    # nothing, and the caller retries the transaction.
    with psycopg.connect(jobs_conninfo) as conn:
        conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        conn.execute("SELECT 1")  # takes the snapshot
        existing = postgres_backend.enqueue(Job(task="t", idempotency_key="k"))
        with pytest.raises(errors.SerializationFailure):
            postgres_backend.enqueue(Job(task="t", idempotency_key="k"), conn=conn)
        conn.rollback()
        # A retried transaction sees the job and gets it back.
        assert postgres_backend.enqueue(Job(task="t", idempotency_key="k"), conn=conn) == existing
        conn.commit()


# Deletes the job that holds the key, then reads nothing: as if the job were
# deleted between enqueue's skipped INSERT and its read-back.
_DELETE_THEN_READ_NOTHING = f"""
    WITH gone AS (
        DELETE FROM taskq_jobs
        WHERE queue = %(queue)s AND idempotency_key = %(idempotency_key)s
        RETURNING id
    )
    SELECT {postgres._JOB_COLUMNS} FROM taskq_jobs WHERE false
"""


def test_enqueue_stores_its_job_if_the_one_with_its_key_is_deleted_meanwhile(
    postgres_backend: PostgresBackend, monkeypatch: pytest.MonkeyPatch
) -> None:
    old = postgres_backend.enqueue(Job(task="old", idempotency_key="k"))
    monkeypatch.setattr(postgres, "_SELECT_BY_KEY", _DELETE_THEN_READ_NOTHING)
    new = Job(task="new", idempotency_key="k")
    # The first INSERT is skipped, the read finds nothing (the old job is
    # gone), and the plain INSERT stores the new job under the freed key.
    assert postgres_backend.enqueue(new) is new
    assert postgres_backend.get(old.id) is None
    assert postgres_backend.get(new.id) == new


def test_enqueue_logs_both_jobs_when_a_key_is_already_used(
    postgres_backend: PostgresBackend, caplog: pytest.LogCaptureFixture
) -> None:
    kept = postgres_backend.enqueue(Job(task="kept", idempotency_key="k"))
    dropped = Job(task="dropped", idempotency_key="k")
    with caplog.at_level(logging.DEBUG, logger="taskq.postgres"):
        postgres_backend.enqueue(dropped)
    [record] = [r for r in caplog.records if r.message.startswith("idempotency key")]
    assert record.__dict__["job_id"] == str(kept.id)
    assert record.__dict__["task"] == "kept"
    assert record.__dict__["idempotency_key"] == "k"
    assert record.__dict__["requested_job_id"] == str(dropped.id)
    assert record.__dict__["requested_task"] == "dropped"


@pytest.mark.usefixtures("postgres_backend")  # empties taskq_jobs afterwards
def test_read_back_by_key_uses_the_idempotency_key_index(jobs_conninfo: str) -> None:
    # A duplicate enqueue should cost an index lookup, not a scan of the
    # table's whole history.
    nodes = _explain(jobs_conninfo, postgres._SELECT_BY_KEY, {"queue": "q", "idempotency_key": "k"})
    assert any(n.get("Index Name") == "taskq_jobs_idempotency_key_idx" for n in nodes), nodes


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
    """The nodes of `query`'s plan, with the planner steered towards indexes.

    The test table is tiny and its statistics depend on what earlier tests
    left behind, so on cost alone the planner may prefer a seq scan, or a
    bitmap scan plus a Sort. Turning those off, and sorting too (it stays
    possible, but only when no plan avoids it), makes the plan the question
    "can an index serve this WHERE and ORDER BY?", which is what the tests
    ask, not "which plan does the planner like today?".
    """
    with psycopg.connect(conninfo) as conn:
        conn.execute("SET LOCAL enable_seqscan = off")
        conn.execute("SET LOCAL enable_bitmapscan = off")
        conn.execute("SET LOCAL enable_sort = off")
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
    # Since D020 the ORDER BY starts with `priority DESC`, so an index without
    # the priority column would fail this test.
    t0 = datetime(2030, 1, 1, tzinfo=UTC)
    params = {"queue": "default", "now": t0, "claim_id": uuid.uuid4(), "locked_until": t0}
    nodes = _explain(jobs_conninfo, _CLAIM, params)
    node_types = [n["Node Type"] for n in nodes]
    assert "Sort" not in node_types and "Incremental Sort" not in node_types, node_types
    assert any(n.get("Index Name") == "taskq_jobs_claim_idx" for n in nodes), nodes


@pytest.mark.usefixtures("postgres_backend")  # empties taskq_jobs afterwards
def test_oldest_due_query_seeks_through_the_claim_index(jobs_conninfo: str) -> None:
    # D034: one probe of the claim index for the highest priority, then one that
    # seeks below the priority just read. Without the seek or the index order,
    # the cost would grow with the number of queued jobs.
    params = {"queue": "default", "now": datetime(2030, 1, 1, tzinfo=UTC)}
    nodes = _explain(jobs_conninfo, _OLDEST_DUE, params)
    node_types = [n["Node Type"] for n in nodes]
    assert "Sort" not in node_types and "Incremental Sort" not in node_types, node_types
    scans = [n for n in nodes if n.get("Relation Name") == "taskq_jobs"]
    assert [n.get("Index Name") for n in scans] == ["taskq_jobs_claim_idx"] * 2, nodes
    assert sum("priority <" in n.get("Index Cond", "") for n in scans) == 1, scans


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


# --- extend_claim (D047) ---------------------------------------------------------


def test_extend_claim_sets_updated_at(
    postgres_backend: PostgresBackend, jobs_conninfo: str
) -> None:
    t0 = datetime(2030, 1, 1, tzinfo=UTC)
    job = postgres_backend.enqueue(Job(task="t", run_at=t0))
    claimed = postgres_backend.claim(now=t0)
    assert claimed is not None
    long_ago = datetime(2000, 1, 1, tzinfo=UTC)
    with psycopg.connect(jobs_conninfo, autocommit=True) as conn:
        conn.execute("UPDATE taskq_jobs SET updated_at = %s WHERE id = %s", (long_ago, job.id))
        postgres_backend.extend_claim(claimed, now=t0)
        row = conn.execute("SELECT updated_at FROM taskq_jobs WHERE id = %s", (job.id,)).fetchone()
    assert row is not None and row[0] > long_ago


def test_extend_claim_that_loses_a_race_with_a_reap_does_not_bring_the_job_back(
    postgres_backend: PostgresBackend, jobs_conninfo: str
) -> None:
    # Another session has already locked the running job and is about to requeue
    # it, as a reap does. The extend must wait for that transaction and then see
    # that the claim is gone, instead of writing a new expiry onto a queued job.
    t0 = datetime(2030, 1, 1, tzinfo=UTC)
    job = postgres_backend.enqueue(Job(task="t", run_at=t0, max_attempts=3))
    claimed = postgres_backend.claim(now=t0, visibility_timeout=timedelta(seconds=1))
    assert claimed is not None
    name = "taskq-race-extend"
    # lock_timeout: a regression that waits forever fails instead of hanging.
    loser = PostgresBackend(
        make_conninfo(_with_options(jobs_conninfo, "-c lock_timeout=10s"), application_name=name)
    )
    outcome: list[BaseException | None] = []

    def extend() -> None:
        try:
            loser.extend_claim(claimed, now=t0, visibility_timeout=timedelta(hours=1))
            outcome.append(None)
        except BaseException as exc:
            outcome.append(exc)

    with psycopg.connect(jobs_conninfo) as winner:
        winner.execute(
            "UPDATE taskq_jobs SET status = 'queued', claim_id = NULL, locked_until = NULL"
            " WHERE id = %s",
            (job.id,),
        )
        thread = threading.Thread(target=extend)
        thread.start()
        _wait_until_blocked_on_a_lock(jobs_conninfo, name)
        winner.commit()
    thread.join(timeout=30)

    assert len(outcome) == 1 and isinstance(outcome[0], ClaimLostError), outcome
    stored = postgres_backend.get(job.id)
    assert stored is not None
    assert (stored.status, stored.claim_id, stored.locked_until) == (JobStatus.QUEUED, None, None)


@pytest.mark.parametrize("extend_commits", [True, False])
def test_reap_skips_a_claim_that_is_being_extended_instead_of_waiting(
    postgres_backend: PostgresBackend, jobs_conninfo: str, extend_commits: bool
) -> None:
    # Another session holds the row of an expired claim, as a heartbeat in flight
    # would. The reap must neither wait for it (lock_timeout turns waiting into a
    # failure, not a hang) nor take the job from under it. If the extend commits,
    # the claim is current for another hour and later reaps leave it; if it rolls
    # back, the next reap takes the job.
    t0 = datetime(2030, 1, 1, tzinfo=UTC)
    job = postgres_backend.enqueue(Job(task="t", run_at=t0))
    assert postgres_backend.claim(now=t0, visibility_timeout=timedelta(seconds=1)) is not None
    impatient = PostgresBackend(_with_options(jobs_conninfo, "-c lock_timeout=2s"))
    later = t0 + timedelta(minutes=1)

    with psycopg.connect(jobs_conninfo) as worker:
        worker.execute(
            "UPDATE taskq_jobs SET locked_until = %s WHERE id = %s",
            (later + timedelta(hours=1), job.id),
        )
        assert impatient.reap(now=later) == 0
        if extend_commits:
            worker.commit()
        else:
            worker.rollback()

    stored = postgres_backend.get(job.id)
    assert stored is not None and stored.status is JobStatus.RUNNING
    assert impatient.reap(now=later) == (0 if extend_commits else 1)


def test_extend_claim_is_logged_with_the_job_fields(
    postgres_backend: PostgresBackend, caplog: pytest.LogCaptureFixture
) -> None:
    t0 = datetime(2030, 1, 1, tzinfo=UTC)
    job = postgres_backend.enqueue(Job(task="slow", queue="q", run_at=t0))
    claimed = postgres_backend.claim("q", now=t0)
    assert claimed is not None
    with caplog.at_level(logging.DEBUG, logger="taskq.postgres"):
        postgres_backend.extend_claim(claimed, now=t0)
    [record] = [r for r in caplog.records if r.getMessage() == "extended claim"]
    fields = {k: getattr(record, k) for k in ("job_id", "queue", "task", "attempt")}
    assert fields == {"job_id": str(job.id), "queue": "q", "task": "slow", "attempt": 1}


# --- dead letters (D015) ---------------------------------------------------------


@pytest.mark.usefixtures("postgres_backend")  # empties taskq_jobs afterwards
@pytest.mark.parametrize("queue", [None, "default"], ids=["all_queues", "one_queue"])
def test_list_dead_query_uses_the_dead_index_without_sorting(
    jobs_conninfo: str, queue: str | None
) -> None:
    # Dead jobs pile up for as long as nobody re-drives them, so the newest
    # `limit` must come straight off the partial index, not from sorting them all.
    nodes = _explain(jobs_conninfo, _LIST_DEAD, {"queue": queue, "limit": 100})
    node_types = [n["Node Type"] for n in nodes]
    assert "Sort" not in node_types and "Incremental Sort" not in node_types, node_types
    assert any(n.get("Index Name") == "taskq_jobs_dead_idx" for n in nodes), nodes


def test_redrive_sets_updated_at(postgres_backend: PostgresBackend, jobs_conninfo: str) -> None:
    job = postgres_backend.enqueue(Job(task="t", status=JobStatus.DEAD))
    long_ago = datetime(2000, 1, 1, tzinfo=UTC)
    with psycopg.connect(jobs_conninfo, autocommit=True) as conn:
        conn.execute("UPDATE taskq_jobs SET updated_at = %s WHERE id = %s", (long_ago, job.id))
        postgres_backend.redrive(job.id)
        row = conn.execute("SELECT updated_at FROM taskq_jobs WHERE id = %s", (job.id,)).fetchone()
    assert row is not None and row[0] > long_ago


def test_list_dead_orders_by_updated_at_not_by_run_at_or_creation(
    postgres_backend: PostgresBackend, jobs_conninfo: str
) -> None:
    a = postgres_backend.enqueue(Job(task="a", status=JobStatus.DEAD))
    b = postgres_backend.enqueue(Job(task="b", status=JobStatus.DEAD))
    with psycopg.connect(jobs_conninfo, autocommit=True) as conn:
        for job, updated_at in (
            (a, datetime(2030, 1, 2, tzinfo=UTC)),
            (b, datetime(2030, 1, 1, tzinfo=UTC)),
        ):
            conn.execute(
                "UPDATE taskq_jobs SET updated_at = %s WHERE id = %s", (updated_at, job.id)
            )
    assert [j.id for j in postgres_backend.list_dead()] == [a.id, b.id]


def test_redrive_is_logged_with_the_job_fields(
    postgres_backend: PostgresBackend, caplog: pytest.LogCaptureFixture
) -> None:
    job = postgres_backend.enqueue(Job(task="t", queue="q", status=JobStatus.DEAD, attempts=3))
    with caplog.at_level(logging.INFO, logger="taskq.postgres"):
        postgres_backend.redrive(job.id)
    [record] = [r for r in caplog.records if r.message.startswith("re-drove")]
    assert (record.job_id, record.queue, record.task) == (str(job.id), "q", "t")  # type: ignore[attr-defined]
    assert record.attempt == 0  # type: ignore[attr-defined]


# --- bulk re-drive (D039) --------------------------------------------------------


def _dead_jobs(backend: PostgresBackend, n: int) -> list[Job]:
    """`n` DEAD jobs, oldest first."""
    return [backend.enqueue(Job(task=f"t{i}", status=JobStatus.DEAD)) for i in range(n)]


def test_redrive_dead_skips_a_locked_job_and_takes_the_next_one(
    postgres_backend: PostgresBackend, jobs_conninfo: str
) -> None:
    newest = _dead_jobs(postgres_backend, 3)[-1]
    impatient = PostgresBackend(_with_options(jobs_conninfo, "-c lock_timeout=2s"))

    with psycopg.connect(jobs_conninfo) as other:
        other.execute("SELECT 1 FROM taskq_jobs WHERE id = %s FOR UPDATE", (newest.id,))
        assert impatient.redrive_dead(limit=2) == 2
        assert [j.id for j in impatient.list_dead()] == [newest.id]
        # 0 although a dead job is left: it is locked.
        assert impatient.redrive_dead() == 0
        other.rollback()

    assert impatient.redrive_dead() == 1


def test_redrive_dead_does_not_wait_for_or_repeat_an_uncommitted_bulk_redrive(
    postgres_backend: PostgresBackend, jobs_conninfo: str
) -> None:
    _dead_jobs(postgres_backend, 5)
    impatient = PostgresBackend(_with_options(jobs_conninfo, "-c lock_timeout=2s"))
    t0 = datetime(2030, 1, 1, tzinfo=UTC)

    with psycopg.connect(jobs_conninfo) as other:
        first = other.execute(_REDRIVE_DEAD, {"queue": None, "limit": 2, "now": t0}).fetchall()
        assert len(first) == 2
        # The other call's two jobs still look dead from here.
        assert len(impatient.list_dead()) == 5
        assert impatient.redrive_dead() == 3
        other.commit()

    assert impatient.list_dead() == []


def test_redrive_dead_keeps_to_the_limit_under_a_nested_loop_plan(
    postgres_backend: PostgresBackend, jobs_conninfo: str
) -> None:
    # With `id IN (SELECT ... LIMIT ...)`, a nested loop may run the subquery
    # again for each row it scans, and each run picks among the jobs not yet
    # updated, so more than `limit` are re-driven. These settings steer the
    # planner to such a plan. The rows are stored newest first, so the scan
    # meets them in the order they are picked: the worst case, in which every
    # row matches. (Stored oldest first, the fault would not show.)
    with psycopg.connect(jobs_conninfo, autocommit=True) as conn:
        conn.execute(
            "INSERT INTO taskq_jobs (task, status, updated_at)"
            " SELECT 't', 'dead', timestamptz '2030-01-01' - i * interval '1 second'"
            " FROM generate_series(1, 50) AS i"
        )
    off = ("hashjoin", "mergejoin", "hashagg", "sort", "material")
    nested = PostgresBackend(
        _with_options(jobs_conninfo, " ".join(f"-c enable_{name}=off" for name in off))
    )

    assert nested.redrive_dead(limit=10) == 10
    assert len(nested.list_dead()) == 40


@pytest.mark.usefixtures("postgres_backend")  # empties taskq_jobs afterwards
@pytest.mark.parametrize("queue", [None, "default"], ids=["all_queues", "one_queue"])
def test_redrive_dead_picks_its_jobs_off_the_dead_index_without_sorting(
    jobs_conninfo: str, queue: str | None
) -> None:
    params = {"queue": queue, "limit": 100, "now": datetime(2030, 1, 1, tzinfo=UTC)}
    nodes = _explain(jobs_conninfo, _REDRIVE_DEAD, params)
    node_types = [n["Node Type"] for n in nodes]
    assert "Sort" not in node_types and "Incremental Sort" not in node_types, node_types
    assert any(n.get("Index Name") == "taskq_jobs_dead_idx" for n in nodes), nodes


def test_redrive_dead_sets_updated_at(
    postgres_backend: PostgresBackend, jobs_conninfo: str
) -> None:
    _dead_jobs(postgres_backend, 2)
    long_ago = datetime(2000, 1, 1, tzinfo=UTC)
    with psycopg.connect(jobs_conninfo, autocommit=True) as conn:
        conn.execute("UPDATE taskq_jobs SET updated_at = %s", (long_ago,))
        postgres_backend.redrive_dead()
        rows = conn.execute("SELECT updated_at FROM taskq_jobs").fetchall()
    assert len(rows) == 2 and all(row[0] > long_ago for row in rows)


def test_redrive_dead_logs_each_job(
    postgres_backend: PostgresBackend, caplog: pytest.LogCaptureFixture
) -> None:
    jobs = [
        postgres_backend.enqueue(Job(task=f"t{i}", queue="q", status=JobStatus.DEAD))
        for i in range(2)
    ]
    with caplog.at_level(logging.INFO, logger="taskq.postgres"):
        assert postgres_backend.redrive_dead() == 2
    records = [r for r in caplog.records if r.message.startswith("re-drove")]
    fields = {(r.job_id, r.queue, r.task, r.attempt) for r in records}  # type: ignore[attr-defined]
    assert len(records) == 2
    assert fields == {(str(job.id), "q", job.task, 0) for job in jobs}


def test_stats_count_only_committed_jobs(
    postgres_backend: PostgresBackend, jobs_conninfo: str
) -> None:
    with psycopg.connect(jobs_conninfo) as conn:
        postgres_backend.enqueue(Job(task="t"), conn=conn)
        assert postgres_backend.stats() == {}
        conn.commit()
    assert postgres_backend.stats()["default"][JobStatus.QUEUED] == 1


# --- rate limits (D026) --------------------------------------------------------

RL_T0 = datetime(2030, 1, 1, tzinfo=UTC)


def _bucket(conninfo: str, queue: str) -> tuple[Any, ...]:
    """The bucket row's values and its xmin (which changes whenever the row is written)."""
    with psycopg.connect(conninfo, autocommit=True) as conn:
        row = conn.execute(
            "SELECT rate, burst, tokens, last, xmin::text FROM taskq_rate_limits WHERE queue = %s",
            (queue,),
        ).fetchone()
    assert row is not None
    return row


@pytest.mark.usefixtures("postgres_backend")  # empties the tables afterwards
@pytest.mark.parametrize(
    ("rate", "burst", "tokens"),
    [
        (0, 1, 0),
        (-1, 1, 0),
        ("NaN", 1, 0),
        ("Infinity", 1, 0),
        (1, 0, 0),
        (1, 1, -1),
        (1, 1, "NaN"),
        (1, 1, "Infinity"),
    ],
)
def test_the_rate_limit_table_refuses_what_ratelimit_refuses(
    jobs_conninfo: str, rate: Any, burst: int, tokens: Any
) -> None:
    with (
        psycopg.connect(jobs_conninfo, autocommit=True) as conn,
        pytest.raises(errors.CheckViolation),
    ):
        conn.execute(
            "INSERT INTO taskq_rate_limits (queue, rate, burst, tokens, last)"
            " VALUES ('q', %s::float8, %s, %s::float8, now())",
            (rate, burst, tokens),
        )


def test_a_rate_limit_round_trips_a_fractional_rate_exactly(
    postgres_backend: PostgresBackend, jobs_conninfo: str
) -> None:
    postgres_backend.set_rate_limit("q", RateLimit(rate=0.1, burst=7), now=RL_T0)
    assert postgres_backend.get_rate_limit("q") == RateLimit(rate=0.1, burst=7)
    rate, burst, tokens, last, _ = _bucket(jobs_conninfo, "q")
    assert (rate, burst, tokens, last) == (0.1, 7, 7.0, RL_T0)


def test_a_claim_that_hands_out_no_job_does_not_write_the_bucket(
    postgres_backend: PostgresBackend, jobs_conninfo: str
) -> None:
    postgres_backend.set_rate_limit("default", RateLimit(rate=1, burst=1), now=RL_T0)
    before = _bucket(jobs_conninfo, "default")
    assert postgres_backend.claim(now=RL_T0) is None  # nothing queued
    postgres_backend.enqueue(Job(task="later", run_at=RL_T0 + timedelta(hours=1)))
    assert postgres_backend.claim(now=RL_T0) is None  # not due
    assert _bucket(jobs_conninfo, "default") == before
    postgres_backend.enqueue(Job(task="now", run_at=RL_T0))
    assert postgres_backend.claim(now=RL_T0) is not None
    after = _bucket(jobs_conninfo, "default")
    assert after[2] == 0.0 and after[4] != before[4]
    # With the bucket empty a due job is refused, and that does not write either.
    postgres_backend.enqueue(Job(task="refused", run_at=RL_T0))
    assert postgres_backend.claim(now=RL_T0) is None
    assert _bucket(jobs_conninfo, "default") == after


def test_a_claim_on_a_limited_queue_waits_for_its_bucket_row_and_other_queues_do_not(
    postgres_backend: PostgresBackend, jobs_conninfo: str
) -> None:
    postgres_backend.set_rate_limit("limited", RateLimit(rate=1, burst=5), now=RL_T0)
    postgres_backend.enqueue(Job(task="a", queue="limited", run_at=RL_T0))
    postgres_backend.enqueue(Job(task="b", queue="free", run_at=RL_T0))
    name = "taskq-bucket-wait"
    claimer = PostgresBackend(
        make_conninfo(_with_options(jobs_conninfo, "-c lock_timeout=10s"), application_name=name)
    )
    outcome: list[Job | BaseException | None] = []

    def claim() -> None:
        try:
            outcome.append(claimer.claim("limited", now=RL_T0))
        except BaseException as exc:
            outcome.append(exc)

    with psycopg.connect(jobs_conninfo) as holder:
        holder.execute("SELECT 1 FROM taskq_rate_limits WHERE queue = 'limited' FOR UPDATE")
        thread = threading.Thread(target=claim)
        thread.start()
        _wait_until_blocked_on_a_lock(jobs_conninfo, name)
        # A queue with no limit never looks at the bucket table's rows.
        assert postgres_backend.claim("free", now=RL_T0) is not None
        assert outcome == []
        holder.commit()
    thread.join(timeout=30)
    assert len(outcome) == 1 and isinstance(outcome[0], Job) and outcome[0].task == "a"


def test_a_limit_cleared_after_the_claim_looked_is_claimed_without_one(
    postgres_backend: PostgresBackend, jobs_conninfo: str
) -> None:
    # `claim` reads the limits table, then locks the bucket row; the limit can be
    # cleared in between. Calling the second step directly with no row models it.
    job = postgres_backend.enqueue(Job(task="t", run_at=RL_T0))
    params = {"queue": "default", "now": RL_T0, "claim_id": uuid.uuid4(), "locked_until": RL_T0}
    with psycopg.connect(jobs_conninfo, autocommit=True) as conn:
        row, next_token_at = _claim_limited(conn, params)
    assert row is not None and row["id"] == job.id
    assert next_token_at is None


def test_set_rate_limit_waits_for_a_claim_on_the_queue_and_then_settles_against_it(
    postgres_backend: PostgresBackend, jobs_conninfo: str
) -> None:
    postgres_backend.set_rate_limit("default", RateLimit(rate=1, burst=4), now=RL_T0)
    for i in range(4):
        postgres_backend.enqueue(Job(task=f"t{i}", run_at=RL_T0))
    name = "taskq-set-wait"
    setter = PostgresBackend(
        make_conninfo(_with_options(jobs_conninfo, "-c lock_timeout=10s"), application_name=name)
    )
    outcome: list[BaseException | None] = []

    def replace() -> None:
        try:
            setter.set_rate_limit("default", RateLimit(rate=1, burst=2), now=RL_T0)
            outcome.append(None)
        except BaseException as exc:
            outcome.append(exc)

    with psycopg.connect(jobs_conninfo) as claiming:
        # A claim in progress: it has taken a token (4 -> 3) and holds the row.
        claiming.execute("UPDATE taskq_rate_limits SET tokens = 3 WHERE queue = 'default'")
        thread = threading.Thread(target=replace)
        thread.start()
        _wait_until_blocked_on_a_lock(jobs_conninfo, name)
        claiming.commit()
    thread.join(timeout=30)
    assert outcome == [None]
    # 3 tokens, cut to the new burst of 2: the replacement saw the claim's write.
    assert _bucket(jobs_conninfo, "default")[2] == 2.0


def test_a_claim_that_finds_no_limit_row_does_not_touch_the_bucket(
    postgres_backend: PostgresBackend, jobs_conninfo: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The other direction of the claim's check-then-claim race: a limit set after
    # the claim looked is not applied to that claim, and nothing is spent.
    postgres_backend.set_rate_limit("default", RateLimit(rate=1, burst=1), now=RL_T0)
    postgres_backend.enqueue(Job(task="a", run_at=RL_T0))
    postgres_backend.enqueue(Job(task="b", run_at=RL_T0))
    before = _bucket(jobs_conninfo, "default")
    monkeypatch.setattr(postgres, "_HAS_LIMIT", "SELECT 1 WHERE %s::text IS NULL AND false")
    assert postgres_backend.claim(now=RL_T0) is not None
    assert postgres_backend.claim(now=RL_T0) is not None  # no bucket to run dry
    assert _bucket(jobs_conninfo, "default") == before


def test_a_refused_claim_logs_when_the_next_token_arrives(
    postgres_backend: PostgresBackend, caplog: pytest.LogCaptureFixture
) -> None:
    postgres_backend.set_rate_limit("default", RateLimit(rate=1, burst=1), now=RL_T0)
    postgres_backend.enqueue(Job(task="t", run_at=RL_T0))
    assert postgres_backend.claim(now=RL_T0) is not None
    caplog.set_level(logging.DEBUG, logger="taskq.postgres")

    assert postgres_backend.claim(now=RL_T0) is None

    [record] = [r for r in caplog.records if r.getMessage() == "queue is rate limited"]
    assert record.__dict__["queue"] == "default"
    assert record.__dict__["next_token_at"] == (RL_T0 + timedelta(seconds=1)).isoformat()


def test_a_queue_name_longer_than_job_allows_still_reads_back_and_runs(
    postgres_backend: PostgresBackend, jobs_conninfo: str
) -> None:
    """Rows written before `Job` limited the queue's length (D043) keep working.

    1,000 ASCII characters fit the claim and idempotency-key indexes, so such a row can
    exist. `Job` refuses to build one, but reading it back must not fail.
    """
    queue = "q" * 1000
    assert len(queue) > MAX_QUEUE_LENGTH
    with pytest.raises(ValueError, match="queue"):
        Job(task="t", queue=queue)
    job_id = uuid.uuid4()
    with psycopg.connect(jobs_conninfo, autocommit=True) as conn:
        conn.execute(
            "INSERT INTO taskq_jobs (id, queue, task, max_attempts) VALUES (%s, %s, 't', 2)",
            (job_id, queue),
        )

    fetched = postgres_backend.get(job_id)
    assert fetched is not None and fetched.queue == queue
    claimed = postgres_backend.claim(queue)
    assert claimed is not None and (claimed.id, claimed.queue) == (job_id, queue)
    postgres_backend.fail(claimed, "boom")
    claimed = postgres_backend.claim(queue)
    assert claimed is not None
    postgres_backend.fail(claimed, "boom again")  # the last attempt: dead
    assert [job.id for job in postgres_backend.list_dead(queue)] == [job_id]
    assert postgres_backend.stats(queue)[queue][JobStatus.DEAD] == 1
    redriven = postgres_backend.redrive(job_id)
    assert (redriven.queue, redriven.status) == (queue, JobStatus.QUEUED)


def _unused_port() -> int:
    """A local TCP port nothing listens on (bound, then released)."""
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def test_ping_succeeds_against_a_reachable_database(postgres_backend: PostgresBackend) -> None:
    assert postgres_backend.ping() is None


def test_ping_raises_for_a_port_nothing_listens_on() -> None:
    backend = PostgresBackend(f"host=127.0.0.1 port={_unused_port()} dbname=x user=x")
    with pytest.raises(psycopg.OperationalError):
        backend.ping()


def test_ping_raises_for_a_database_that_does_not_exist(database_url: str) -> None:
    """Connecting and logging in count, not only a TCP handshake."""
    backend = PostgresBackend(
        make_conninfo(database_url, dbname=f"taskq_absent_{uuid.uuid4().hex}")
    )
    with pytest.raises(psycopg.OperationalError):
        backend.ping()


def test_ping_gives_up_on_a_server_that_accepts_a_connection_and_never_answers() -> None:
    """The bound that keeps a hung database from holding a probe's thread (D050).

    The kernel completes the TCP handshake for a listening socket that never calls
    accept(), so libpq connects and then waits for a reply that does not come. libpq
    rounds a `connect_timeout` below 2 s up to 2 s, so this takes about two seconds.
    """
    with socket.socket() as silent:
        silent.bind(("127.0.0.1", 0))
        silent.listen(1)
        port = silent.getsockname()[1]
        backend = PostgresBackend(f"host=127.0.0.1 port={port} dbname=x user=x", ping_timeout=1)
        started = time.monotonic()
        with pytest.raises(psycopg.OperationalError, match=r"(?i)timeout"):
            backend.ping()
        elapsed = time.monotonic() - started
    assert elapsed < 10  # generous: the limit is about 2 s, and no limit would wait for ever


@pytest.mark.parametrize("bad", [0, -1, 3601, True, False, 1.5, 2.0, "3", None])
def test_ping_timeout_must_be_a_whole_number_of_seconds_from_1_to_3600(bad: Any) -> None:
    """libpq reads `connect_timeout=0.5` as 0, which means no limit at all: refuse it."""
    with pytest.raises(ValueError, match="ping_timeout"):
        PostgresBackend("dbname=x", ping_timeout=bad)


@pytest.mark.parametrize("ok", [1, 3, 3600])
def test_ping_timeout_accepts_the_ends_of_its_range(ok: int) -> None:
    PostgresBackend("dbname=x", ping_timeout=ok)


def _serve_login_then(
    listener: socket.socket, behaviour: str, done: threading.Event
) -> threading.Thread:
    """A fake Postgres that completes the login and then goes quiet or hangs up.

    It reads the startup packet, answers AuthenticationOk, BackendKeyData and
    ReadyForQuery (so libpq reports a finished connection), reads the client's next
    message (the query), and then either stays silent until `done` is set
    (`"silent"`) or closes the connection (`"close"`). The kernel acknowledges
    everything the client sends, so no TCP-level timeout can notice the silence: only
    a deadline in the client can.
    """

    def serve() -> None:
        conn, _ = listener.accept()
        with conn:
            (length,) = struct.unpack("!I", conn.recv(4))
            remaining = length - 4
            while remaining > 0:
                remaining -= len(conn.recv(remaining))
            conn.sendall(b"R" + struct.pack("!II", 8, 0))  # AuthenticationOk
            conn.sendall(b"K" + struct.pack("!III", 12, 1, 2))  # BackendKeyData
            conn.sendall(b"Z" + struct.pack("!I", 5) + b"I")  # ReadyForQuery, idle
            conn.recv(1024)  # the query
            if behaviour == "silent":
                done.wait(30)  # bounded, so a failing run cannot hang the suite

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    return thread


def test_ping_gives_up_on_a_server_that_logs_in_and_then_stops_answering() -> None:
    """The query stage has its own deadline (D050).

    `connect_timeout` ends only while connecting, and a server-side `statement_timeout`
    is never applied by a server that has stopped reading. The connection is finished
    at once, so this takes about `ping_timeout` seconds, not libpq's 2 s minimum for
    connecting.
    """
    done = threading.Event()
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        port = listener.getsockname()[1]
        thread = _serve_login_then(listener, "silent", done)
        backend = PostgresBackend(
            f"host=127.0.0.1 port={port} dbname=x user=x sslmode=disable", ping_timeout=1
        )
        started = time.monotonic()
        try:
            with pytest.raises(psycopg.OperationalError, match=r"did not answer"):
                backend.ping()
            elapsed = time.monotonic() - started
        finally:
            done.set()
            thread.join(10)
    assert 1 <= elapsed < 10  # not earlier than the deadline, and far from waiting for ever


def test_ping_raises_for_a_server_that_hangs_up_after_the_login() -> None:
    done = threading.Event()
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        port = listener.getsockname()[1]
        thread = _serve_login_then(listener, "close", done)
        backend = PostgresBackend(
            f"host=127.0.0.1 port={port} dbname=x user=x sslmode=disable", ping_timeout=5
        )
        started = time.monotonic()
        with pytest.raises(psycopg.OperationalError):
            backend.ping()
        thread.join(10)
    assert time.monotonic() - started < 4  # the closed connection is noticed, not waited out


def test_ping_leaves_the_callers_conninfo_alone_and_closes_its_connection(
    monkeypatch: pytest.MonkeyPatch, jobs_conninfo: str
) -> None:
    """Only `connect_timeout` is added, so a caller's `options` (a search_path) survive."""
    connects: list[tuple[tuple[Any, ...], dict[str, Any]]] = []
    opened: list[psycopg.Connection[Any]] = []
    real_connect = psycopg.connect

    def connect(*args: Any, **kwargs: Any) -> psycopg.Connection[Any]:
        connects.append((args, kwargs))
        conn = real_connect(*args, **kwargs)
        opened.append(conn)
        return conn

    monkeypatch.setattr(postgres.psycopg, "connect", connect)
    assert "options" in conninfo_to_dict(jobs_conninfo)  # the fixture sets a search_path
    PostgresBackend(jobs_conninfo, ping_timeout=7).ping()

    assert connects == [((jobs_conninfo,), {"autocommit": True, "connect_timeout": 7})]
    assert [conn.closed for conn in opened] == [True]


def test_ping_works_in_a_process_with_more_than_1024_open_descriptors(
    postgres_backend: PostgresBackend,
) -> None:
    """`select.select` raises ValueError for such a descriptor: /readyz would say 503."""
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    wanted = 1200
    if hard != resource.RLIM_INFINITY and hard < wanted + 100:
        pytest.skip("the hard limit on open files is too low")
    if soft != resource.RLIM_INFINITY and soft < wanted + 100:
        resource.setrlimit(resource.RLIMIT_NOFILE, (wanted + 100, hard))
    held: list[int] = []
    try:
        while len(held) < wanted:
            held.append(os.open(os.devnull, os.O_RDONLY))
        assert held[-1] > 1024  # so the connection's own descriptor is too
        assert postgres_backend.ping() is None
    finally:
        for fd in held:
            os.close(fd)
        resource.setrlimit(resource.RLIMIT_NOFILE, (soft, hard))
