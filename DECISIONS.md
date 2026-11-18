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
