"""Tests for the Postgres test environment itself.

These check that the database the Postgres-backed tests rely on is actually
reachable and is the version we target, and that the skip/require switch in
pg_env.py behaves as documented.
"""

from __future__ import annotations

import psycopg
import pytest
from pg_env import PostgresRequiredError, database_url_from_env, database_url_or_skip

URL = "postgresql://taskq:taskq@localhost:5432/taskq"


def test_postgres_is_reachable_and_v16_or_newer(database_url: str) -> None:
    with psycopg.connect(database_url, connect_timeout=5) as conn:
        row = conn.execute("SELECT 1").fetchone()
        server_version = conn.info.server_version
    assert row == (1,)
    # server_version is e.g. 160004 for 16.4; we develop and test against 16.
    assert server_version >= 160000


@pytest.mark.parametrize("require", ["", "0", "1"])
def test_database_url_used_when_set(require: str) -> None:
    env = {"DATABASE_URL": URL, "TASKQ_REQUIRE_POSTGRES": require}
    assert database_url_from_env(env) == URL


@pytest.mark.parametrize(
    "env",
    [{}, {"DATABASE_URL": ""}, {"DATABASE_URL": "  "}, {"TASKQ_REQUIRE_POSTGRES": "0"}],
)
def test_missing_database_url_skips_locally(env: dict[str, str]) -> None:
    assert database_url_from_env(env) is None


@pytest.mark.parametrize(
    "env", [{"TASKQ_REQUIRE_POSTGRES": "1"}, {"DATABASE_URL": "", "TASKQ_REQUIRE_POSTGRES": "1"}]
)
def test_missing_database_url_fails_when_required(env: dict[str, str]) -> None:
    with pytest.raises(PostgresRequiredError):
        database_url_from_env(env)


@pytest.mark.parametrize("value", ["true", "yes", "2"])
def test_invalid_require_flag_is_rejected_not_ignored(value: str) -> None:
    with pytest.raises(PostgresRequiredError, match="must be '0' or '1'"):
        database_url_from_env({"TASKQ_REQUIRE_POSTGRES": value})


def test_fixture_logic_skips_without_database() -> None:
    with pytest.raises(pytest.skip.Exception):
        database_url_or_skip({})


def test_fixture_logic_fails_not_skips_when_required() -> None:
    with pytest.raises(pytest.fail.Exception, match="TASKQ_REQUIRE_POSTGRES=1"):
        database_url_or_skip({"TASKQ_REQUIRE_POSTGRES": "1"})


def test_fixture_logic_returns_url() -> None:
    assert database_url_or_skip({"DATABASE_URL": URL}) == URL
