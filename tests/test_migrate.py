"""Tests for the migration runner (taskq.migrate) and the jobs schema.

Postgres-backed tests each run in their own throwaway schema (via
`search_path`), so they start from an empty database and cannot interfere
with each other or with other tests sharing the session database.
"""

from __future__ import annotations

import re
import threading
import time
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path

import psycopg
import pytest
from pg_env import fresh_schema
from psycopg import IsolationLevel, errors, sql

from taskq import Job, JobStatus, PostgresBackend
from taskq.job import MAX_IDEMPOTENCY_KEY_LENGTH
from taskq.migrate import Migration, load_migrations, main, migrate

PACKAGED = [
    "0001_jobs",
    "0002_claim_expiry",
    "0003_idempotency_key",
    "0004_dead_index",
    "0005_priority",
    "0006_rate_limits",
]


# --- loading migration files (no database needed) ---------------------------


def test_packaged_migrations_load_in_order() -> None:
    migrations = load_migrations()
    assert [m.name for m in migrations] == PACKAGED
    assert [m.version for m in migrations] == [1, 2, 3, 4, 5, 6]
    assert b"CREATE TABLE taskq_jobs" in migrations[0].sql


def test_load_sorts_by_version_and_ignores_other_files(tmp_path: Path) -> None:
    (tmp_path / "0010_later.sql").write_text("SELECT 10;")
    (tmp_path / "0002_earlier.sql").write_text("SELECT 2;")
    (tmp_path / "README.md").write_text("not a migration")
    (tmp_path / "0003_subdir.sql").mkdir()
    assert [m.name for m in load_migrations(tmp_path)] == ["0002_earlier", "0010_later"]


@pytest.mark.parametrize("filename", ["1_short.sql", "0001-dash.sql", "0001_Upper.sql", "jobs.sql"])
def test_load_rejects_badly_named_sql_files(tmp_path: Path, filename: str) -> None:
    (tmp_path / filename).write_text("SELECT 1;")
    with pytest.raises(ValueError, match="must be named like"):
        load_migrations(tmp_path)


def test_load_rejects_duplicate_versions(tmp_path: Path) -> None:
    (tmp_path / "0001_a.sql").write_text("SELECT 1;")
    (tmp_path / "0001_b.sql").write_text("SELECT 1;")
    with pytest.raises(ValueError, match="share version 1"):
        load_migrations(tmp_path)


_TRANSACTION_CONTROL = re.compile(
    r"\b(BEGIN|START\s+TRANSACTION|COMMIT|ROLLBACK|CONCURRENTLY|VACUUM)\b", re.IGNORECASE
)


@pytest.mark.parametrize("migration", load_migrations(), ids=lambda m: m.name)
def test_packaged_migrations_can_run_in_one_transaction(migration: Migration) -> None:
    # migrate() relies on running every migration inside its own transaction
    # (DECISIONS.md D006); a COMMIT or CONCURRENTLY in a file would break that.
    code = re.sub(r"--[^\n]*", "", migration.sql.decode())
    assert _TRANSACTION_CONTROL.search(code) is None


# --- applying migrations (Postgres) ------------------------------------------


@pytest.fixture
def conninfo(database_url: str) -> Iterator[str]:
    """Connection string whose default schema is a fresh, empty one, dropped afterwards."""
    with fresh_schema(database_url) as info:
        yield info


def _exists(conn: psycopg.Connection[tuple[object, ...]], relation: str) -> bool:
    row = conn.execute("SELECT to_regclass(%s) IS NOT NULL", (relation,)).fetchone()
    assert row is not None
    return bool(row[0])


def _recorded(conn: psycopg.Connection[tuple[object, ...]]) -> list[str]:
    rows = conn.execute("SELECT name FROM taskq_migrations ORDER BY version").fetchall()
    return [str(name) for (name,) in rows]


@pytest.mark.parametrize("autocommit", [False, True], ids=["transaction", "autocommit"])
def test_migrate_creates_jobs_table(conninfo: str, autocommit: bool) -> None:
    with psycopg.connect(conninfo, autocommit=autocommit) as conn:
        assert migrate(conn) == PACKAGED
    with psycopg.connect(conninfo) as conn:
        assert _recorded(conn) == PACKAGED


def test_column_defaults_match_job(conninfo: str) -> None:
    # An application may enqueue with a raw INSERT in its own transaction (D001);
    # that should give the same job as Job(task=...).
    expected = Job(task="t")
    with psycopg.connect(conninfo) as conn:
        migrate(conn)
        row = conn.execute(
            "INSERT INTO taskq_jobs (task) VALUES ('t') RETURNING "
            "id IS NOT NULL, queue, payload, status, attempts, max_attempts, last_error"
        ).fetchone()
    assert row == (
        True,
        expected.queue,
        expected.payload,
        expected.status.value,
        expected.attempts,
        expected.max_attempts,
        expected.last_error,
    )


def test_migrate_twice_is_a_noop(conninfo: str) -> None:
    with psycopg.connect(conninfo) as conn:
        assert migrate(conn) == PACKAGED
        conn.execute(
            "INSERT INTO taskq_jobs (id, queue, task, max_attempts) VALUES (%s, 'q', 't', 1)",
            (uuid.uuid4(),),
        )
        conn.commit()

        assert migrate(conn) == []
        assert _recorded(conn) == PACKAGED
        count = conn.execute("SELECT count(*) FROM taskq_jobs").fetchone()
    assert count == (1,)


def test_only_new_migrations_are_applied(conninfo: str) -> None:
    extra = Migration(version=100, name="0100_extra", sql=b"CREATE TABLE extra (x int);")
    with psycopg.connect(conninfo) as conn:
        migrate(conn)
        assert migrate(conn, [*load_migrations(), extra]) == ["0100_extra"]
        assert _recorded(conn) == [*PACKAGED, "0100_extra"]


def test_different_migration_recorded_under_same_version_is_an_error(conninfo: str) -> None:
    ours = Migration(version=100, name="0100_ours", sql=b"SELECT 1;")
    theirs = Migration(version=100, name="0100_theirs", sql=b"SELECT 1;")
    with psycopg.connect(conninfo) as conn:
        migrate(conn, [*load_migrations(), theirs])
        with pytest.raises(RuntimeError, match="'0100_theirs' as version 100"):
            migrate(conn, [*load_migrations(), ours])


def test_migrate_rejects_duplicate_versions(conninfo: str) -> None:
    a = Migration(version=1, name="0001_a", sql=b"SELECT 1;")
    b = Migration(version=1, name="0001_b", sql=b"SELECT 1;")
    with psycopg.connect(conninfo) as conn, pytest.raises(ValueError, match="share version 1"):
        migrate(conn, [a, b])


def test_failed_migration_leaves_database_unchanged(conninfo: str) -> None:
    broken = Migration(
        version=100, name="0100_broken", sql=b"CREATE TABLE extra (x int); SELECT no_such_column;"
    )
    with psycopg.connect(conninfo) as conn:
        with pytest.raises(errors.UndefinedColumn):
            migrate(conn, [*load_migrations(), broken])
        conn.rollback()
        # Nothing from the failed run was kept, not even the earlier, valid migration.
        assert not _exists(conn, "taskq_jobs")
        assert not _exists(conn, "extra")
        assert not _exists(conn, "taskq_migrations")

        assert migrate(conn) == PACKAGED


def test_claim_index_matches_the_claim_order_and_is_partial_on_queued_jobs(
    conninfo: str,
) -> None:
    with psycopg.connect(conninfo) as conn:
        migrate(conn)
        row = conn.execute(
            "SELECT indexdef FROM pg_indexes WHERE indexname = 'taskq_jobs_claim_idx'"
        ).fetchone()
    assert row is not None
    indexdef = str(row[0])
    assert "(queue, priority DESC, run_at, created_at)" in indexdef
    assert "WHERE (status = 'queued'::text)" in indexdef


def test_reap_index_is_partial_on_running_jobs(conninfo: str) -> None:
    with psycopg.connect(conninfo) as conn:
        migrate(conn)
        row = conn.execute(
            "SELECT indexdef FROM pg_indexes WHERE indexname = 'taskq_jobs_reap_idx'"
        ).fetchone()
    assert row is not None
    indexdef = str(row[0])
    assert "(locked_until)" in indexdef
    assert "WHERE (status = 'running'::text)" in indexdef


def test_dead_index_is_partial_on_dead_jobs_newest_first(conninfo: str) -> None:
    with psycopg.connect(conninfo) as conn:
        migrate(conn)
        row = conn.execute(
            "SELECT indexdef FROM pg_indexes WHERE indexname = 'taskq_jobs_dead_idx'"
        ).fetchone()
    assert row is not None
    indexdef = str(row[0])
    assert "(updated_at DESC, id)" in indexdef
    assert "WHERE (status = 'dead'::text)" in indexdef


def test_idempotency_key_index_is_unique_and_partial(conninfo: str) -> None:
    with psycopg.connect(conninfo) as conn:
        migrate(conn)
        row = conn.execute(
            "SELECT indexdef FROM pg_indexes WHERE indexname = 'taskq_jobs_idempotency_key_idx'"
        ).fetchone()
    assert row is not None
    indexdef = str(row[0])
    assert indexdef.startswith("CREATE UNIQUE INDEX")
    assert "(queue, idempotency_key)" in indexdef
    assert "WHERE (idempotency_key IS NOT NULL)" in indexdef


def test_schema_accepts_the_longest_idempotency_key_in_any_script(conninfo: str) -> None:
    # 255 four-byte characters: the CHECK counts characters, not bytes, and the
    # widest key Job accepts still fits in a btree index entry.
    key = "\N{KEY}" * MAX_IDEMPOTENCY_KEY_LENGTH
    with psycopg.connect(conninfo) as conn:
        migrate(conn)
        conn.execute("INSERT INTO taskq_jobs (task, idempotency_key) VALUES ('t', %s)", (key,))


def test_jobs_claimed_before_the_claim_expiry_migration_become_reapable(conninfo: str) -> None:
    # A job left RUNNING by a claim made before 0002 has no claim_id, so no
    # ack/fail can finish it; the migration gives it an expiry so reap can.
    running, queued = uuid.uuid4(), uuid.uuid4()
    with psycopg.connect(conninfo) as conn:
        migrate(conn, load_migrations()[:1])
        conn.execute(
            "INSERT INTO taskq_jobs (id, task, status, attempts) VALUES"
            " (%s, 't', 'running', 1), (%s, 't', 'queued', 0)",
            (running, queued),
        )
        conn.commit()
        assert migrate(conn) == PACKAGED[1:]
        conn.commit()
    backend = PostgresBackend(conninfo)
    backfilled = backend.get(running)
    assert backfilled is not None
    assert backfilled.locked_until == datetime(1970, 1, 1, tzinfo=UTC)
    # Any reap takes it, whatever its clock says.
    assert backend.reap(now=datetime(1970, 1, 1, tzinfo=UTC)) == 1
    reaped, untouched = backend.get(running), backend.get(queued)
    assert reaped is not None and reaped.status is JobStatus.QUEUED
    assert untouched is not None and untouched.locked_until is None


def test_jobs_that_exist_before_the_priority_migration_get_priority_zero(conninfo: str) -> None:
    old, raw = uuid.uuid4(), uuid.uuid4()
    with psycopg.connect(conninfo) as conn:
        migrate(conn, load_migrations()[:4])
        conn.execute("INSERT INTO taskq_jobs (id, task) VALUES (%s, 't')", (old,))
        conn.commit()
        assert migrate(conn) == PACKAGED[4:]
        # A raw INSERT that does not mention priority, as the previous release
        # (or an application's own SQL) would write it, is a priority-0 job too.
        conn.execute("INSERT INTO taskq_jobs (id, task) VALUES (%s, 't')", (raw,))
        conn.commit()
    backend = PostgresBackend(conninfo)
    for job_id in (old, raw):
        job = backend.get(job_id)
        assert job is not None and job.priority == 0


@pytest.mark.parametrize(
    ("column", "value"),
    [
        ("status", "paused"),
        ("max_attempts", 0),
        ("attempts", -1),
        ("task", ""),
        ("idempotency_key", ""),
        ("idempotency_key", "k" * (MAX_IDEMPOTENCY_KEY_LENGTH + 1)),
    ],
)
def test_schema_rejects_invalid_values(conninfo: str, column: str, value: object) -> None:
    row: dict[str, object] = {"queue": "q", "task": "t", "max_attempts": 1, column: value}
    insert = sql.SQL("INSERT INTO taskq_jobs (id, {}) VALUES (%s, {})").format(
        sql.SQL(", ").join(map(sql.Identifier, row)),
        sql.SQL(", ").join(sql.Placeholder() * len(row)),
    )
    with psycopg.connect(conninfo) as conn:
        migrate(conn)
        with pytest.raises(errors.CheckViolation):
            conn.execute(insert, (uuid.uuid4(), *row.values()))


@pytest.mark.parametrize("status", list(JobStatus))
def test_schema_accepts_every_job_status(conninfo: str, status: JobStatus) -> None:
    # Fails if a state is added to JobStatus without a migration widening the CHECK.
    with psycopg.connect(conninfo) as conn:
        migrate(conn)
        conn.execute("INSERT INTO taskq_jobs (task, status) VALUES ('t', %s)", (status.value,))


def _wait_for_advisory_lock_wait(
    observer: psycopg.Connection[tuple[object, ...]], pid: int
) -> None:
    """Block until backend `pid` is waiting on an advisory lock (fail after 10 s)."""
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        waiting = observer.execute(
            "SELECT 1 FROM pg_locks WHERE pid = %s AND locktype = 'advisory' AND NOT granted",
            (pid,),
        ).fetchone()
        if waiting:
            return
        time.sleep(0.01)
    pytest.fail(f"backend {pid} never waited on the migration advisory lock")


@pytest.mark.parametrize(
    "isolation",
    [None, IsolationLevel.REPEATABLE_READ, IsolationLevel.SERIALIZABLE],
    ids=["default", "repeatable_read", "serializable"],
)
def test_concurrent_migrate_applies_each_migration_once(
    conninfo: str, isolation: IsolationLevel | None
) -> None:
    """A second migrate() waits on the advisory lock, then finds nothing to do.

    Deterministic: the first caller's transaction is held open until the second
    is observed blocked on the lock, so the race window is forced, not hoped for.
    The second connection's default isolation level must not matter: migrate()
    runs its own transaction as READ COMMITTED.
    """
    results: dict[str, list[str]] = {}
    failures: list[BaseException] = []

    with (
        psycopg.connect(conninfo) as first,
        psycopg.connect(conninfo) as second,
        psycopg.connect(conninfo, autocommit=True) as observer,
    ):
        second.isolation_level = isolation

        def run_second() -> None:
            try:
                results["second"] = migrate(second)
            except BaseException as exc:
                failures.append(exc)

        thread = threading.Thread(target=run_second)
        with first.transaction():
            # Runs in a savepoint, so the lock is held until this block commits.
            results["first"] = migrate(first)
            thread.start()
            _wait_for_advisory_lock_wait(observer, second.info.backend_pid)
        thread.join(timeout=10)
        assert not thread.is_alive()

        assert failures == []
        assert results == {"first": PACKAGED, "second": []}
        assert _recorded(observer) == PACKAGED


def test_outer_transaction_must_be_read_committed(conninfo: str) -> None:
    with psycopg.connect(conninfo) as conn:
        conn.isolation_level = IsolationLevel.REPEATABLE_READ
        with conn.transaction(), pytest.raises(RuntimeError, match="READ COMMITTED"):
            migrate(conn)


def test_migrate_in_callers_transaction_commits_with_it(conninfo: str) -> None:
    with psycopg.connect(conninfo) as conn:
        conn.execute("SELECT 1")  # opens an implicit transaction
        assert migrate(conn) == PACKAGED
        conn.rollback()
        assert not _exists(conn, "taskq_jobs")

        conn.execute("SELECT 1")
        assert migrate(conn) == PACKAGED
        conn.commit()
        assert _exists(conn, "taskq_jobs")


def test_cli_migrates_database_url(
    conninfo: str, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("DATABASE_URL", conninfo)
    assert main() == 0
    assert capsys.readouterr().out == "".join(f"applied {name}\n" for name in PACKAGED)
    assert main() == 0
    assert capsys.readouterr().out == "database is up to date\n"


def test_cli_requires_database_url(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.delenv("DATABASE_URL", raising=False)
    assert main() == 2
    assert "DATABASE_URL is not set" in capsys.readouterr().err
