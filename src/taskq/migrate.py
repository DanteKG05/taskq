"""Apply taskq's SQL migrations to a Postgres database.

Migrations are plain SQL files shipped inside the package
(`taskq/migrations/NNNN_description.sql`). `migrate()` applies the ones not
yet recorded in the `taskq_migrations` table, in version order. See
DECISIONS.md D006 for why it works this way.

From the command line, with `DATABASE_URL` set:

    python -m taskq.migrate
"""

from __future__ import annotations

import logging
import os
import re
import sys
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from importlib.resources import files
from importlib.resources.abc import Traversable
from typing import Any

import psycopg
from psycopg.pq import TransactionStatus

logger = logging.getLogger(__name__)

_FILENAME = re.compile(r"^(\d{4})_([a-z0-9_]+)\.sql$")

# Key for the transaction-level advisory lock that serializes concurrent
# migrate() calls against the same database. Any constant works as long as
# nothing else in the database uses it; this one is "taskq" in ASCII.
MIGRATION_LOCK_KEY = 0x7461736B71


@dataclass(frozen=True)
class Migration:
    version: int
    name: str  # file name without ".sql", e.g. "0001_jobs"
    # bytes, not str: psycopg accepts bytes as a query, whereas a str read from
    # a file is not a LiteralString and would fail `mypy --strict`.
    sql: bytes


def load_migrations(directory: Traversable | None = None) -> list[Migration]:
    """Read migration files from `directory` (default: the packaged ones), sorted by version.

    Raises ValueError for a `.sql` file whose name is not `NNNN_description.sql`
    or for two files with the same version number. Other files are ignored.
    """
    if directory is None:
        directory = files("taskq") / "migrations"
    migrations: list[Migration] = []
    for entry in directory.iterdir():
        if not entry.is_file() or not entry.name.endswith(".sql"):
            continue
        match = _FILENAME.match(entry.name)
        if match is None:
            raise ValueError(
                f"migration file {entry.name!r} must be named like '0001_description.sql'"
            )
        migrations.append(
            Migration(
                version=int(match.group(1)),
                name=entry.name.removesuffix(".sql"),
                sql=entry.read_bytes(),
            )
        )
    by_version = _by_version(migrations)
    return [by_version[v] for v in sorted(by_version)]


def migrate(
    conn: psycopg.Connection[Any], migrations: Sequence[Migration] | None = None
) -> list[str]:
    """Apply pending migrations and return the names of those applied.

    Returns an empty list if the database is already up to date, so calling
    this repeatedly is safe. Everything happens in one READ COMMITTED
    transaction that holds an advisory lock: concurrent callers wait for each
    other instead of applying the same migration twice, and a migration that
    fails leaves the database unchanged.

    If `conn` is already in a transaction, the work runs in a savepoint inside
    it, so the changes and the lock last until the caller commits or rolls
    back. That outer transaction must be READ COMMITTED; under a stricter level
    its snapshot could predate another caller's migrations.

    Raises ValueError if `migrations` has two entries with the same version,
    and RuntimeError if the database recorded a different migration under one
    of these version numbers.
    """
    if migrations is None:
        migrations = load_migrations()
    pending = _by_version(migrations)
    outermost = conn.info.transaction_status == TransactionStatus.IDLE
    applied: list[str] = []
    with conn.transaction():
        if outermost:
            # A REPEATABLE READ or SERIALIZABLE snapshot would be taken by the
            # lock statement below, before the lock is granted, and would miss
            # migrations committed by the caller we waited for.
            conn.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        else:
            _require_read_committed(conn)
        conn.execute("SELECT pg_advisory_xact_lock(%s)", (MIGRATION_LOCK_KEY,))
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS taskq_migrations (
                version    integer     PRIMARY KEY,
                name       text        NOT NULL,
                applied_at timestamptz NOT NULL DEFAULT now()
            )
            """
        )
        recorded = dict(conn.execute("SELECT version, name FROM taskq_migrations").fetchall())
        for version in sorted(pending):
            migration = pending[version]
            if version in recorded:
                if recorded[version] != migration.name:
                    raise RuntimeError(
                        f"database recorded migration {recorded[version]!r} as version "
                        f"{version}, but this code's version {version} is {migration.name!r}"
                    )
                continue
            # No parameters, so psycopg sends this with the simple query
            # protocol, which allows several statements in one file.
            conn.execute(migration.sql)
            conn.execute(
                "INSERT INTO taskq_migrations (version, name) VALUES (%s, %s)",
                (version, migration.name),
            )
            applied.append(migration.name)
    # Logged only once the block has exited without error, so a failed run never
    # logs migrations that were rolled back. (In savepoint mode they are still
    # subject to the caller's commit.)
    for name in applied:
        logger.info("applied migration", extra={"migration": name})
    return applied


def _by_version(migrations: Iterable[Migration]) -> dict[int, Migration]:
    by_version: dict[int, Migration] = {}
    for migration in migrations:
        if migration.version in by_version:
            raise ValueError(
                f"migrations {by_version[migration.version].name!r} and {migration.name!r} "
                f"share version {migration.version}"
            )
        by_version[migration.version] = migration
    return by_version


def _require_read_committed(conn: psycopg.Connection[Any]) -> None:
    row = conn.execute("SELECT current_setting('transaction_isolation')").fetchone()
    level = row[0] if row else None
    if level != "read committed":
        raise RuntimeError(
            f"migrate() needs a READ COMMITTED transaction, but the caller's is {level!r}"
        )


def main() -> int:
    """`python -m taskq.migrate`: migrate the database at `DATABASE_URL`."""
    url = os.environ.get("DATABASE_URL", "").strip()
    if not url:
        print("DATABASE_URL is not set", file=sys.stderr)
        return 2
    with psycopg.connect(url) as conn:
        applied = migrate(conn)
    for name in applied:
        print(f"applied {name}")
    if not applied:
        print("database is up to date")
    return 0


if __name__ == "__main__":
    sys.exit(main())
