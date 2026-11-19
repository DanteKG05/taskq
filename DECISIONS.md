# Design decisions

Short, append-only log of design choices. Each entry: context, decision, alternatives considered, consequences. Newest at the bottom. Reference the PR that made the decision.

---

## D001: Postgres as the queue store

**Context:** A job queue needs durable storage and safe concurrent claiming.
**Decision:** Store jobs in a Postgres table; claim with `SELECT … FOR UPDATE SKIP LOCKED`.
**Alternatives:** Redis (fast, but weaker durability and no transactional enqueue with app data); RabbitMQ/SQS (extra infrastructure, less to learn about building the queue itself).
**Consequences:** Transactional enqueue is possible. Throughput ceiling is lower than Redis; M7 benchmarks should quantify it.

## D002: At-least-once delivery

**Context:** Exactly-once delivery is not achievable across a worker crash between "do work" and "ack."
**Decision:** Guarantee at-least-once. Tasks are expected to be idempotent; M4 adds idempotency keys to help.
**Consequences:** A job can run twice after a crash. Documented clearly for users.

## D003: Backend protocol + shared contract tests

**Context:** We want a fast in-memory backend for tests and a real Postgres backend.
**Decision:** Define `Backend` as a `typing.Protocol`. All backends run the same contract test suite (parametrize the fixture when Postgres lands).
**Consequences:** Behavioral drift between backends is caught by tests, not in production.

## D004: Minimal runtime dependencies

**Decision:** Core library has zero runtime dependencies until M1 (then `psycopg[binary]` v3). Web/CLI/metrics deps go in optional extras. Any new dependency needs an entry here.

## D005: psycopg 3 driver and the Postgres test environment

**Context:** M1 starts the Postgres backend. We need a driver, a local database, and CI coverage that cannot quietly turn into skipped tests. D004 deferred the driver choice to M1.
**Decision:** Add `psycopg[binary]>=3.2,<4` as the first runtime dependency. Local dev uses `docker-compose.yml` (Postgres 16); CI runs the same image as a service container. Tests find the database through `DATABASE_URL`. Postgres-backed tests skip when it is unset, but CI also sets `TASKQ_REQUIRE_POSTGRES=1`, which turns a missing `DATABASE_URL` into a failure. The contract-test `backend` fixture is parametrized over `memory` and `postgres` (the `postgres` param skips until `PostgresBackend` exists, #3). (PR #9)
**Alternatives:** psycopg2 (mature, but no native async, older API, maintenance-only); asyncpg (fast, but async-only and its own non-DB-API interface, which would force the whole worker to be async); plain `psycopg` (pure-Python, but needs a system libpq); `psycopg[c]` (fastest, but needs libpq headers and a compiler); `[binary]` ships a wheel with libpq bundled, so `pip install` just works for users and CI; testcontainers (starts Postgres from pytest, but adds a dependency and a Docker requirement to every test run).
**Consequences:** One runtime dependency. psycopg's docs recommend that *libraries* depend on plain `psycopg` and leave `[binary]`/`[c]` to the application; we knowingly deviate for zero-setup installs while taskq is a self-contained project, at the cost that consumers can't drop the bundled libpq wheel (and platforms without a `psycopg-binary` wheel can't install). Revisit (plain `psycopg` plus a `binary` extra) if taskq is published as a library. `pytest` still works with no database; full coverage needs `docker compose up -d` locally and is enforced in CI.
