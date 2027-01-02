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
import throughput
from pg_env import database_url_or_skip, fresh_schema

from taskq import Backend, InMemoryBackend, PostgresBackend
from taskq.migrate import migrate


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
            conn.execute("TRUNCATE taskq_jobs, taskq_rate_limits")


@pytest.fixture(params=["memory", "postgres"])
def backend(request: pytest.FixtureRequest) -> Iterator[Backend]:
    if request.param == "memory":
        yield InMemoryBackend()
    else:
        yield request.getfixturevalue("postgres_backend")


@pytest.fixture
def created_schemas(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Names of the benchmark scratch schemas this test creates, and no one else's."""
    names: list[str] = []
    new_name = throughput._scratch_name

    def recording() -> str:
        names.append(new_name())
        return names[-1]

    monkeypatch.setattr(throughput, "_scratch_name", recording)
    return names
