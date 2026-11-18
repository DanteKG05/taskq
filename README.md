# taskq

A durable background job queue for Python, backed by Postgres. Think a small, readable Celery/Sidekiq: enqueue a job, and a pool of workers runs it with at-least-once delivery, retries with backoff, a dead-letter state for jobs that keep failing, per-queue rate limits, and Prometheus metrics.

## Status

🚧 **Milestone 0: core model.** The job lifecycle and an in-memory reference backend with a contract test suite. See the [roadmap](#roadmap) and open issues.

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

Development uses an AI-assisted workflow: a builder agent proposes changes as pull requests, a panel of reviewer agents critiques them, and I set direction, review the discussion, and own the design decisions. See [AGENTS.md](AGENTS.md).
