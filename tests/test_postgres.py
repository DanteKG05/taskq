"""PostgresBackend behavior beyond the shared contract tests in test_backend.py.

Transactional enqueue: a job enqueued on the caller's connection commits or
rolls back together with the caller's other writes (DECISIONS.md D001, D007).
Claim: rows locked by other sessions are skipped, not waited on, and the claim
query is served by the partial claim index without a sort (D006, D009).
"""

from __future__ import annotations

import threading
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta, timezone
from typing import Any

import psycopg
import pytest
from psycopg import errors
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from psycopg.pq import TransactionStatus

from taskq import Job, PostgresBackend
from taskq.postgres import _CLAIM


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
    claimed = tokyo.claim(now=datetime(2030, 1, 1, 10, tzinfo=UTC))
    assert claimed is not None and claimed.id == job.id
    assert claimed.run_at == run_at
    assert claimed.run_at.tzinfo is UTC


def _plan_nodes(node: dict[str, Any]) -> Iterator[dict[str, Any]]:
    yield node
    for child in node.get("Plans", []):
        yield from _plan_nodes(child)


@pytest.mark.usefixtures("postgres_backend")  # empties taskq_jobs afterwards
def test_claim_query_uses_the_claim_index_without_sorting(jobs_conninfo: str) -> None:
    # The claim index (D006) is only useful if Postgres can read the oldest due
    # job straight off it: an index scan on taskq_jobs_claim_idx and no Sort.
    # enable_seqscan=off stops the planner from preferring a seq scan just
    # because the test table is tiny; it still chooses among the indexes.
    with psycopg.connect(jobs_conninfo) as conn:
        conn.execute("SET LOCAL enable_seqscan = off")
        row = conn.execute(
            "EXPLAIN (FORMAT JSON) " + _CLAIM,
            {"queue": "default", "now": datetime(2030, 1, 1, tzinfo=UTC)},
        ).fetchone()
        conn.rollback()
    assert row is not None
    plan = row[0]  # psycopg already decodes the json result
    assert isinstance(plan, list)
    nodes = list(_plan_nodes(plan[0]["Plan"]))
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
