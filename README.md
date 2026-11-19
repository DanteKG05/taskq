# taskq

A durable background job queue for Python, backed by Postgres. Think a small, readable Celery/Sidekiq: enqueue a job, and a pool of workers runs it with at-least-once delivery, retries with backoff, a dead-letter state for jobs that keep failing, per-queue rate limits, and Prometheus metrics.

## Status

🚧 **Milestone 1: Postgres backend.** M0 (job lifecycle, in-memory reference backend, contract test suite) is done; the Postgres dev environment, CI service container and schema migrations are in place, and the Postgres backend is in progress. See the [roadmap](#roadmap) and open issues.

## Why Postgres?

Most apps already run Postgres. Using it as the queue means one fewer system to operate, and jobs can be enqueued **in the same transaction** as the business data that created them. That rules out the "row committed but job lost" class of bugs. Workers claim jobs with `SELECT … FOR UPDATE SKIP LOCKED`, so many workers can pull from one table without blocking each other or double-claiming.

## Job lifecycle

```
QUEUED ──claim──▶ RUNNING ──ack──▶ SUCCEEDED
   ▲                 │
   └────retry────────┤ attempts < max_attempts (with backoff)
                     └──────────▶ DEAD (dead-letter, inspectable, re-drivable)
```

## Architecture

| Module | Responsibility |
|---|---|
| `taskq.job` | `Job` model and status enum |
| `taskq.backend` | `Backend` protocol + `InMemoryBackend` reference impl |
| `taskq.migrate` | Applies the SQL migrations in `taskq/migrations/` (jobs table, claim index) |
| `taskq.postgres` | Postgres backend (`SKIP LOCKED`) *(planned)* |
| `taskq.worker` | Worker pool, task registry, graceful shutdown, visibility timeouts *(planned)* |
| `taskq.api` | HTTP admin API: enqueue, inspect, re-drive dead jobs *(planned)* |

Every backend must pass the same contract tests in `tests/test_backend.py`. Design reasoning lives in [DECISIONS.md](DECISIONS.md).

## Roadmap

- [x] M0: Job model, backend contract, in-memory backend, CI
- [ ] M1: Postgres backend with `SKIP LOCKED`, migrations, Docker Compose, CI service container
- [ ] M2: Worker pool + task registry + graceful shutdown
- [ ] M3: Retries with exponential backoff + jitter; visibility timeout / stuck-job reaper
- [ ] M4: Dead-letter inspection and re-drive; idempotency keys
- [ ] M5: Admin HTTP API (FastAPI) + CLI
- [ ] M6: Per-queue rate limiting and priorities
- [ ] M7: Prometheus metrics, structured logging, load-test benchmarks

## Development

```bash
python -m venv .venv && . .venv/bin/activate
pip install -e ".[dev]"
ruff check . && ruff format --check . && mypy && pytest
```

`pytest` runs without a database; Postgres-backed tests are skipped. To run them, start the local Postgres 16 and point `DATABASE_URL` at it:

```bash
docker compose up -d
export DATABASE_URL=postgresql://taskq:taskq@localhost:5432/taskq
pytest
```

To create or update the taskq tables in a database, run `python -m taskq.migrate` with `DATABASE_URL` set (or call `taskq.migrate.migrate(conn)` from Python). It is safe to run repeatedly and from several processes at once.

If a local Postgres already uses port 5432, run `TASKQ_PG_PORT=5433 docker compose up -d` and use port 5433 in `DATABASE_URL`.

CI runs the same Postgres 16 image as a service container and sets `TASKQ_REQUIRE_POSTGRES=1`, so the Postgres tests fail instead of skipping if the database is missing there.

Development uses an AI-assisted workflow: a builder agent proposes changes as pull requests, a panel of reviewer agents critiques them, and I set direction, review the discussion, and own the design decisions. See [AGENTS.md](AGENTS.md).
