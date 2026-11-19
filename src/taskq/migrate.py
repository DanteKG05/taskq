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
from collections.abc import Sequence
from dataclasses import dataclass
from importlib.resources import files
from importlib.resources.abc import Traversable
from typing import Any

import psycopg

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
    sql: bytes


def load_migrations(directory: Traversable | None = None) -> list[Migration]:
    """Read migration files from `directory` (default: the packaged ones), sorted by version.

    Raises ValueError for a `.sql` file whose name is not `NNNN_description.sql`
    or for two files with the same version number. Other files are ignored.
    """
    if directory is None:
        directory = files("taskq") / "migrations"
    by_version: dict[int, Migration] = {}
    for entry in directory.iterdir():
        if not entry.is_file() or not entry.name.endswith(".sql"):
            continue
        match = _FILENAME.match(entry.name)
        if match is None:
            raise ValueError(
                f"migration file {entry.name!r} must be named like '0001_description.sql'"
            )
        version = int(match.group(1))
        name = entry.name.removesuffix(".sql")
        if version in by_version:
            raise ValueError(
                f"migrations {by_version[version].name!r} and {name!r} share version {version}"
            )
        by_version[version] = Migration(version=version, name=name, sql=entry.read_bytes())
    return [by_version[v] for v in sorted(by_version)]


def migrate(
    conn: psycopg.Connection[Any], migrations: Sequence[Migration] | None = None
) -> list[str]:
    """Apply pending migrations and return the names of those applied.

    Returns an empty list if the database is already up to date, so calling
    this repeatedly is safe. Everything happens in one transaction (a
    savepoint if `conn` is already inside one) that holds an advisory lock:
    concurrent callers wait for each other instead of applying the same
    migration twice, and a migration that fails leaves the database unchanged.
    """
    if migrations is None:
        migrations = load_migrations()
    applied: list[str] = []
    with conn.transaction():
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
        done = {version for (version,) in conn.execute("SELECT version FROM taskq_migrations")}
        for migration in sorted(migrations, key=lambda m: m.version):
            if migration.version in done:
                continue
            # No parameters, so psycopg sends this with the simple query
            # protocol, which allows several statements in one file.
            conn.execute(migration.sql)
            conn.execute(
                "INSERT INTO taskq_migrations (version, name) VALUES (%s, %s)",
                (migration.version, migration.name),
            )
            logger.info("applied migration", extra={"migration": migration.name})
            applied.append(migration.name)
    return applied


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
