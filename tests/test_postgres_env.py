"""Tests for the Postgres test environment itself.

These check that the database the Postgres-backed tests rely on is actually
reachable and is the version we target, and that the skip/require switch in
conftest.py behaves as documented.
"""

from __future__ import annotations

import psycopg
import pytest
from conftest import PostgresRequiredError, database_url_from_env

URL = "postgresql://taskq:taskq@localhost:5432/taskq"


def test_postgres_is_reachable_and_v16_or_newer(database_url: str) -> None:
    with psycopg.connect(database_url, connect_timeout=5) as conn:
        row = conn.execute("SELECT 1").fetchone()
        server_version = conn.info.server_version
    assert row == (1,)
    # server_version is e.g. 160004 for 16.4; we develop and test against 16.
    assert server_version >= 160000


def test_database_url_used_when_set() -> None:
    assert database_url_from_env({"DATABASE_URL": URL}) == URL


def test_database_url_set_wins_even_when_required() -> None:
    env = {"DATABASE_URL": URL, "TASKQ_REQUIRE_POSTGRES": "1"}
    assert database_url_from_env(env) == URL


@pytest.mark.parametrize("env", [{}, {"DATABASE_URL": ""}, {"DATABASE_URL": "  "}])
def test_missing_database_url_skips_locally(env: dict[str, str]) -> None:
    assert database_url_from_env(env) is None


@pytest.mark.parametrize(
    "env", [{"TASKQ_REQUIRE_POSTGRES": "1"}, {"DATABASE_URL": "", "TASKQ_REQUIRE_POSTGRES": "1"}]
)
def test_missing_database_url_fails_when_required(env: dict[str, str]) -> None:
    with pytest.raises(PostgresRequiredError):
        database_url_from_env(env)
