"""How the test suite finds its Postgres database.

Postgres-backed tests read the database location from `DATABASE_URL` (see
docker-compose.yml). Locally, if it is unset, they are skipped so `pytest`
works without Docker. CI sets `TASKQ_REQUIRE_POSTGRES=1`, which turns a
missing `DATABASE_URL` into a test failure, so Postgres coverage cannot
silently disappear from CI (DECISIONS.md D005).

This lives in a plain module rather than conftest.py so tests can import it
without relying on pytest's conftest import mechanics.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator, Mapping
from contextlib import contextmanager

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import make_conninfo

DATABASE_URL_ENV = "DATABASE_URL"
REQUIRE_POSTGRES_ENV = "TASKQ_REQUIRE_POSTGRES"


class PostgresRequiredError(RuntimeError):
    """Postgres tests are required (CI) but no database was configured."""


def _postgres_required(environ: Mapping[str, str]) -> bool:
    value = environ.get(REQUIRE_POSTGRES_ENV, "").strip()
    if value in ("", "0"):
        return False
    if value == "1":
        return True
    # Reject anything else (e.g. "true") instead of guessing: silently treating
    # it as "not required" is exactly the failure this switch exists to prevent.
    raise PostgresRequiredError(f"{REQUIRE_POSTGRES_ENV} must be '0' or '1', got {value!r}")


def database_url_from_env(environ: Mapping[str, str]) -> str | None:
    """Return the test database URL, or None if Postgres tests should be skipped.

    Raises PostgresRequiredError if Postgres is required but `DATABASE_URL`
    is unset or empty, or if `TASKQ_REQUIRE_POSTGRES` has an invalid value.
    """
    required = _postgres_required(environ)
    url = environ.get(DATABASE_URL_ENV, "").strip()
    if url:
        return url
    if required:
        raise PostgresRequiredError(
            f"{REQUIRE_POSTGRES_ENV}=1 but {DATABASE_URL_ENV} is not set; "
            "Postgres tests must run here"
        )
    return None


def database_url_or_skip(environ: Mapping[str, str]) -> str:
    """Like `database_url_from_env`, but skips or fails the current test."""
    try:
        url = database_url_from_env(environ)
    except PostgresRequiredError as exc:
        message = str(exc)
    else:
        if url is None:
            pytest.skip(f"{DATABASE_URL_ENV} not set; run `docker compose up -d` to enable")
        return url
    # Outside the except block so the report shows one clean line, not a chained traceback.
    pytest.fail(message, pytrace=False)


@contextmanager
def fresh_schema(database_url: str) -> Iterator[str]:
    """Create an empty, uniquely named schema and yield a conninfo that uses it.

    The yielded connection string sets `search_path` to the new schema, so
    tables created through it (e.g. by `migrate()`) cannot collide with other
    tests sharing the database. The schema is dropped on exit.
    """
    schema = f"taskq_test_{uuid.uuid4().hex[:12]}"
    with psycopg.connect(database_url, autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
    try:
        yield make_conninfo(database_url, options=f"-c search_path={schema}")
    finally:
        with psycopg.connect(database_url, autocommit=True) as admin:
            admin.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


def existing_schemas(database_url: str, schemas: list[str]) -> list[str]:
    """The names among `schemas` that exist in the database (were scratch schemas dropped?)."""
    with psycopg.connect(database_url, autocommit=True) as conn:
        query = "SELECT nspname FROM pg_namespace WHERE nspname = ANY(%s)"
        return [name for (name,) in conn.execute(query, (schemas,))]
