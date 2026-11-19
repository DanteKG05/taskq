"""Shared fixtures.

Contract tests take the `backend` fixture, which is parametrized over every
backend so each one runs the same suite (DECISIONS.md D003). How the Postgres
database is located, skipped locally and required in CI is in pg_env.py.
"""

from __future__ import annotations

import os
from collections.abc import Iterator

import psycopg
import pytest
from pg_env import database_url_or_skip, fresh_schema

from taskq import Backend, InMemoryBackend, PostgresBackend
from taskq.migrate import migrate


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line(
        "markers",
        "postgres_pending(reason): the test uses a PostgresBackend operation that is not "
        "implemented yet; on the postgres backend it is a strict xfail that only accepts "
        "NotImplementedError",
    )


@pytest.fixture(scope="session")
def database_url() -> str:
    """URL of the Postgres test database; skips (or fails in CI) if none is configured."""
    return database_url_or_skip(os.environ)


@pytest.fixture(scope="session")
def jobs_conninfo(database_url: str) -> Iterator[str]:
    """Conninfo for a migrated schema shared by the session's Postgres backend tests."""
    with fresh_schema(database_url) as conninfo:
        with psycopg.connect(conninfo) as conn:
            migrate(conn)
        yield conninfo


@pytest.fixture
def postgres_backend(jobs_conninfo: str) -> Iterator[PostgresBackend]:
    try:
        yield PostgresBackend(jobs_conninfo)
    finally:
        # The schema is shared by the whole session, so empty the table after
        # each test to keep tests independent.
        with psycopg.connect(jobs_conninfo, autocommit=True) as conn:
            conn.execute("TRUNCATE taskq_jobs")


@pytest.fixture(params=["memory", "postgres"])
def backend(request: pytest.FixtureRequest) -> Iterator[Backend]:
    if request.param == "memory":
        yield InMemoryBackend()
        return

    pending = request.node.get_closest_marker("postgres_pending")
    if pending is not None:
        # strict: the test fails as soon as the operation is implemented (XPASS),
        # so the marker has to be removed. raises=: any other error is a real failure.
        request.applymarker(
            pytest.mark.xfail(raises=NotImplementedError, strict=True, reason=pending.args[0])
        )
    yield request.getfixturevalue("postgres_backend")
