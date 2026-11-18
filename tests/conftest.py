"""Shared fixtures.

Contract tests take the `backend` fixture, which is parametrized over every
backend so each one runs the same suite (DECISIONS.md D003).

Postgres-backed tests need a database. They read its location from
`DATABASE_URL` (see docker-compose.yml). Locally, if `DATABASE_URL` is unset
they are skipped so `pytest` works without Docker. CI sets
`TASKQ_REQUIRE_POSTGRES=1`, which turns a missing `DATABASE_URL` into a test
failure, so Postgres coverage cannot silently disappear from CI.
"""

from __future__ import annotations

import os
from collections.abc import Mapping

import pytest

from taskq import Backend, InMemoryBackend

DATABASE_URL_ENV = "DATABASE_URL"
REQUIRE_POSTGRES_ENV = "TASKQ_REQUIRE_POSTGRES"


class PostgresRequiredError(RuntimeError):
    """Postgres tests are required (CI) but no database was configured."""


def database_url_from_env(environ: Mapping[str, str]) -> str | None:
    """Return the test database URL, or None if Postgres tests should be skipped.

    Raises PostgresRequiredError if `TASKQ_REQUIRE_POSTGRES=1` but
    `DATABASE_URL` is unset or empty.
    """
    url = environ.get(DATABASE_URL_ENV, "").strip()
    if url:
        return url
    if environ.get(REQUIRE_POSTGRES_ENV) == "1":
        raise PostgresRequiredError(
            f"{REQUIRE_POSTGRES_ENV}=1 but {DATABASE_URL_ENV} is not set; "
            "Postgres tests must run here"
        )
    return None


@pytest.fixture(scope="session")
def database_url() -> str:
    """URL of the Postgres test database; skips the test if none is configured."""
    try:
        url = database_url_from_env(os.environ)
    except PostgresRequiredError as exc:
        pytest.fail(str(exc), pytrace=False)
    if url is None:
        pytest.skip(f"{DATABASE_URL_ENV} not set; run `docker compose up -d` to enable")
    return url


@pytest.fixture(params=["memory", "postgres"])
def backend(request: pytest.FixtureRequest) -> Backend:
    if request.param == "memory":
        return InMemoryBackend()
    # Resolve the database first so a misconfigured CI fails loudly even
    # before the Postgres backend exists.
    request.getfixturevalue("database_url")
    pytest.skip("PostgresBackend not implemented yet (#3)")
