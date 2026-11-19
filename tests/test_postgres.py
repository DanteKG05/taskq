"""PostgresBackend behavior beyond the shared contract tests in test_backend.py.

Mainly transactional enqueue: a job enqueued on the caller's connection
commits or rolls back together with the caller's other writes (DECISIONS.md
D001, D007).
"""

from __future__ import annotations

import threading
from datetime import UTC, datetime, timedelta, timezone

import psycopg
import pytest
from psycopg import errors
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from psycopg.pq import TransactionStatus

from taskq import Job, PostgresBackend


class Boom(Exception):
    pass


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
    options = conninfo_to_dict(jobs_conninfo).get("options", "")
    tokyo = PostgresBackend(
        make_conninfo(jobs_conninfo, options=f"{options} -c TimeZone=Asia/Tokyo")
    )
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
