# Agent guide: taskq

Instructions for any AI agent working in this repo. The daily workflow (builder → review panel → deliberation → merge) is in [docs/agent-pipeline.md](docs/agent-pipeline.md). Follow it.

## Project goal
A small, production-shaped job queue on Postgres that is correct under concurrency, well-tested, and easy for its owner (Dante) to explain in a backend/infrastructure interview. Favor clarity over cleverness.

## Commands
```bash
python -m venv .venv && . .venv/bin/activate
pip install -e ".[dev]"
ruff check . && ruff format --check .
mypy
pytest
```
CI runs exactly lint, format check, mypy (strict), and pytest (`.github/workflows/ci.yml`). Once the Postgres backend exists, CI also runs a Postgres service container and the contract tests run against both backends.

## Conventions
- Python 3.12+, `src/` layout, full type hints, `mypy --strict` clean.
- Every backend must pass the shared contract tests in `tests/test_backend.py` (parametrize the `backend` fixture).
- Concurrency claims (no double-claim, no lost jobs) must have a test that actually exercises concurrency.
- Inject time (`now=` parameters or a clock) so tests are deterministic. No sleep-based flaky tests.
- SQL lives in plain `.sql` migration files under `migrations/`, applied by a tiny migration runner. No ORM (see DECISIONS.md).
- Use `logging` with structured `extra=` fields (`job_id`, `queue`, `task`, `attempt`).
- New runtime dependencies need a DECISIONS.md entry.

## Milestones
Tracked as issue labels `M0`…`M7`, matching the README roadmap. Do them in order.
