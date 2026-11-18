"""Shared fixtures.

Contract tests take the `backend` fixture, which is parametrized over every
backend so each one runs the same suite (DECISIONS.md D003). How the Postgres
database is located, skipped locally and required in CI is in pg_env.py.
"""

from __future__ import annotations

import os
from collections.abc import Iterator

import pytest
from pg_env import database_url_or_skip

from taskq import Backend, InMemoryBackend


@pytest.fixture(scope="session")
def database_url() -> str:
    """URL of the Postgres test database; skips (or fails in CI) if none is configured."""
    return database_url_or_skip(os.environ)


@pytest.fixture(params=["memory", "postgres"])
def backend(request: pytest.FixtureRequest) -> Iterator[Backend]:
    # A generator so backends that hold resources (the Postgres one) can add
    # per-test cleanup after the yield.
    if request.param == "memory":
        yield InMemoryBackend()
        return
    # Resolve the database first so a misconfigured CI fails loudly even
    # before the Postgres backend exists.
    request.getfixturevalue("database_url")
    pytest.skip("PostgresBackend not implemented yet (#3)")
