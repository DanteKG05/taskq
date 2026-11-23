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

## D006: Migration runner, jobs schema and the claim index

**Context:** M1 needs a jobs table and a way to create and evolve it. AGENTS.md rules out an ORM (and with it Alembic): SQL lives in plain `.sql` files applied by a small runner.
**Decision:**
- Migrations are `NNNN_description.sql` files in `src/taskq/migrations/`, inside the package, so an installed taskq can find them with `importlib.resources`; a top-level `migrations/` directory would not ship in the wheel. `taskq.migrate.migrate(conn)` applies the ones not yet recorded in a `taskq_migrations` table, in version order, and returns what it applied; `python -m taskq.migrate` does the same for `DATABASE_URL`.
- The whole run is one READ COMMITTED transaction holding `pg_advisory_xact_lock` (READ COMMITTED so the second caller, once it gets the lock, sees what the first committed; a stricter snapshot would be taken before the lock is granted). Two processes migrating at once (e.g. several workers starting together) serialize on the lock, and the second finds nothing to do instead of failing on `CREATE TABLE`. A failing migration rolls back the whole run, so the database is never left half-migrated. Migrations therefore must not use statements that cannot run in a transaction (e.g. `CREATE INDEX CONCURRENTLY`); we will revisit if one is ever needed.
- Tables are prefixed `taskq_` (`taskq_jobs`, `taskq_migrations`) because taskq is meant to live in the application's own database, so jobs can be enqueued in the same transaction as business data (D001).
- `status` is `text` with a `CHECK` constraint rather than a Postgres `ENUM`: adding a state later is a one-line constraint swap, while a new enum value cannot be used in the same transaction that adds it.
- **Claim index:** `CREATE INDEX taskq_jobs_claim_idx ON taskq_jobs (queue, run_at, created_at) WHERE status = 'queued'`. A claim looks for the oldest due job in one queue (`WHERE queue = $1 AND status = 'queued' AND run_at <= $2 ORDER BY run_at, created_at LIMIT 1`). Making the index partial keeps it to the rows that are actually waiting: finished and dead jobs, which can be most of the table, are never in it, so it stays small and the claim cost does not grow with history. The column order matches the query (equality on `queue`, then the `run_at, created_at` order the in-memory backend uses), so Postgres can return the first entry of an index range scan with no sort. `created_at` is a tie-breaker for jobs due at the same instant, which the issue's `(queue, run_at)` would have left to a sort. (PR #13)

**Alternatives:** Alembic or yoyo-migrations (more features, but a new dependency, and Alembic wants SQLAlchemy); `CREATE TABLE IF NOT EXISTS` with no tracking table (cannot express later changes such as new columns); one transaction per migration (a failure keeps earlier migrations of the same run, which is also a consistent state, but "all or nothing" is simpler to reason about while we have few migrations); a full (non-partial) index on `(status, queue, run_at)` (works, but grows with every finished job).
**Consequences:** No down-migrations: fixing a bad migration means writing a new one. Applied migrations are tracked by version and name (a different migration recorded under the same version is an error), not by checksum, so editing an already-released `.sql` file is not detected; released migration files must be treated as immutable. `updated_at` is set by the backend's `UPDATE`s, not by a trigger.

## D007: PostgresBackend connections and transactional enqueue

**Context:** `PostgresBackend` (#3) must be safe to share between threads (the contract suite's concurrency test drives one backend instance from 8 threads), and `enqueue` must be able to join the caller's transaction so a job commits or rolls back with the business data that created it (D001).
**Decision:**
- `PostgresBackend(conninfo)` opens a short-lived autocommit connection per operation (`psycopg.connect`) and closes it afterwards. Each operation is one statement, so nothing spans calls and no connection is ever shared between threads.
- `enqueue(job, *, conn=None)`: with `conn`, the `INSERT` runs on the caller's connection and the backend neither commits nor rolls back; the job exists for other sessions only once the caller commits. The keyword is an extra on `PostgresBackend`, not part of the `Backend` protocol, because "a database transaction" means nothing to the in-memory backend. `PostgresBackend` still satisfies the protocol structurally, and a `TYPE_CHECKING` assignment in `postgres.py` makes mypy check that. (PR #18)
**Alternatives:** One `psycopg.Connection` per backend (psycopg lets several threads use a connection but serializes their operations, so threads would queue behind each other, and any transaction on it would be shared by all of them); `psycopg_pool.ConnectionPool` (amortizes connection setup, but is a new dependency and adds lifecycle to manage: opening, closing, sizing); a connection factory argument (flexible, but more API than we need before the worker exists).
**Consequences:** Every call pays for a new connection (a TCP and auth round trip, a few ms locally). That is acceptable while the worker loop does not exist; once the worker loop exists, #21 measures it; switching to a pool should only change how `PostgresBackend` gets a connection, not its methods or callers. A duplicate job id raises `psycopg.errors.UniqueViolation` on Postgres, while `InMemoryBackend` overwrites; the contract does not cover duplicate ids yet (#19).

## D008: Job timestamps must be timezone-aware

**Context:** `Job.run_at` and `created_at` are stored in `timestamptz` columns (D006). Postgres reads a naive timestamp in the session's `TimeZone`, so the stored instant would depend on connection settings; `InMemoryBackend.claim` would raise `TypeError` comparing a naive `run_at` with its aware `now`.
**Decision:** `Job.__post_init__` raises `ValueError` if `run_at` or `created_at` is naive. Timestamps read back from Postgres are converted to UTC, whatever the session `TimeZone`, so they look like the ones `Job` creates by default. (PR #18)
**Alternatives:** Assume naive means UTC and attach `tzinfo` (silently wrong for callers who meant local time); validate only in `PostgresBackend.enqueue` (the in-memory backend would still accept jobs it cannot claim, so the backends would drift).
**Consequences:** Callers must pass aware datetimes, e.g. `datetime.now(UTC)`. This applies to every backend.

## D009: Claiming with `FOR UPDATE SKIP LOCKED`

**Context:** Many workers poll the same queue. A claim must hand each due job to exactly one worker (no double claims), must never leave a job unclaimable (no lost jobs), and should not make workers wait on each other.
**Decision:**
- `PostgresBackend.claim` is one autocommit statement: `UPDATE taskq_jobs SET status = 'running', attempts = attempts + 1 … WHERE id = (SELECT id … WHERE queue = $1 AND status = 'queued' AND run_at <= $2 ORDER BY run_at, created_at LIMIT 1 FOR UPDATE SKIP LOCKED) RETURNING …`. The row lock is held only for that statement; the RUNNING status, not a lock, is what keeps the job claimed afterwards.
- `SKIP LOCKED` makes a claim pass over rows another claim has locked and take the next due job, instead of queueing behind that claim. Under READ COMMITTED, `FOR UPDATE` re-checks the `WHERE` against the newest version of a row it locks, so a job another worker has just claimed and committed no longer matches `status = 'queued'` and is not taken again.
- The subquery is compared with `=`, not `IN`: a scalar subquery is an InitPlan that runs once, while `IN (…)` can be planned as a join that re-runs `LIMIT 1` and claims more than one row.
- `claim`'s `now` defaults to the worker's clock (`datetime.now(UTC)`), as in `InMemoryBackend`, and must be timezone-aware in every backend (a naive `now` raises `ValueError`; this extends D008 to the claim side).

**Alternatives:**
- *Advisory locks* (`pg_try_advisory_lock(hashtext(id::text))` while scanning candidates): the lock lives outside the row, so the query must still filter out already-claimed jobs, session-level advisory locks must be released explicitly (and leak if a connection is reused without releasing them), and the planner may evaluate the lock function on rows the `LIMIT` later discards, taking locks nobody uses. Row locks with `SKIP LOCKED` are released by the statement's commit and are what Postgres designed for this.
- *Plain `FOR UPDATE`* (no `SKIP LOCKED`): correct, but every concurrent claim waits on the same oldest row, so workers serialize.
- *`SERIALIZABLE` and retry on serialization failure*: correct, but concurrent claims mostly conflict on the same row, so throughput collapses into retries.
- *The database clock* (`now()`) as the default `now`: one clock for all workers, but producers set `run_at` with their own clocks anyway, and the two backends would then default differently.

**Consequences:** Claims do not block each other; contention costs a skipped row, not a wait. Claim order is strict FIFO by `(run_at, created_at)` per queue only among unlocked rows: under concurrency a claim may take the second-oldest job while the oldest is being claimed by someone else. Scheduling precision depends on clock sync between producers and workers (NTP); a worker whose clock runs ahead claims scheduled jobs early by the skew. Because of `SKIP LOCKED`, `claim` can return None while due jobs exist, if every one of them is row-locked by another session (claims in flight, or an application transaction holding `FOR UPDATE` on job rows); the worker loop must not read None as "queue empty" and back off for long. The claim statement uses two clocks: `run_at <= now` compares with the worker's clock, while `updated_at = now()` is database time, so `updated_at` is not comparable with a worker's `now`; the M3 reaper must choose its clock deliberately. A job claimed by a worker that then dies stays RUNNING until the M3 visibility timeout / reaper exists. Covered by the contract concurrency test (8 threads, each claim on its own connection, 500 jobs, every job ends RUNNING with `attempts == 1`), a test that holds a row lock in another session and checks the claim skips it (`lock_timeout` turns a regression into a failure, not a hang), and an `EXPLAIN` test that the real claim SQL uses `taskq_jobs_claim_idx` with no Sort node, so the D006 index reasoning stays tested. (PR #22)

## D010: `ack` and `fail` as compare-and-set updates

**Context:** M1's last piece is finishing a claimed job on Postgres (#5) with the in-memory backend's semantics: `ack` marks a RUNNING job SUCCEEDED; `fail` records the error and requeues the job if attempts remain, otherwise marks it DEAD; both refuse a job that is not RUNNING (ValueError) or does not exist (KeyError). Two calls can race on one job: a duplicate ack, a worker's ack against another's fail, and from M3 a worker finishing a job the reaper has already requeued (#24).
**Decision:**
- Each operation is one autocommit `UPDATE taskq_jobs SET … WHERE id = $1 AND status = 'running' RETURNING …`: the status check and the write are a single atomic step. Under READ COMMITTED, an `UPDATE` that finds the row locked by a concurrent one waits, then re-checks its `WHERE` against the committed row, so the second of two racing calls matches nothing instead of overwriting the first.
- `fail` decides between retry and dead in SQL (`CASE WHEN attempts >= max_attempts THEN 'dead' ELSE 'queued' END`), reading the row it is updating, not a value the caller read earlier. `attempts` already counts the current run because `claim` increments it (D009). `run_at` is left alone, so a failed job is due again at once until retry backoff (#8) sets it.
- Only when the `UPDATE` matches no row does the backend read the job's status, to raise KeyError (no such job) or ValueError (not RUNNING). That read is after the fact, so the status in the message may already have moved on; the update itself was atomic either way.
- `last_error` is kept after a later successful ack, as a record of the last failure.

**Alternatives:** `SELECT … FOR UPDATE`, check in Python, then `UPDATE`, in one transaction (exact error messages, but the atomicity then depends on a lock held across Python code instead of one statement, and the `WHERE` clause that #24 will extend with a claim identity would be split between SQL and Python; it also adds a transaction and three round trips per call on top of the connection D007 already opens, to make only the error path more precise); a single statement that also reports why it did not match (e.g. a CTE that locks the row and joins it with the `UPDATE`; possible, but much harder to read and reason about than a plain conditional `UPDATE`); computing the next status in Python from the claimed `Job` (the caller's copy can be stale, so a stale `attempts` could resurrect a job that should be dead).
**Consequences:** ack/fail are one round trip on the normal path and safe to call concurrently; the contract suite races ack against fail on the same jobs in both backends, and a Postgres test holds a conflicting update open to check the waiting call re-checks rather than overwrites. The guard is "the job is RUNNING", not "this worker owns the claim": a worker that lost its claim (M3 reaper) and a job that was re-claimed since cannot yet be told apart. #24 must extend the `WHERE` with a claim identity (e.g. the claim's attempt number or expiry) so a stale worker's ack/fail matches nothing. (PR #25)

## D012: Retry backoff (exponential, full jitter, capped) and `fail(retry_at=)`

(D011 is taken by the task registry and worker loop, PR #28.)

**Context:** A failed job with attempts left is requeued due at once (D010), so a handler that fails because a dependency is down retries immediately and burns its attempts in seconds, and many jobs failing together retry together. M3 adds backoff (#8). Two questions: which formula, and how the backend learns when the job is due again.
**Decision:**
- **Formula:** `taskq.retry.Backoff(base=1 s, cap=10 min)`. After failed attempt *n* (the claimed job's `attempts`, which the claim already counted, D009), the delay is drawn uniformly from `[0, min(cap, base · 2^(n−1))]` ("full jitter"). The ceiling doubles per attempt so a persistent failure backs off quickly; the cap keeps a job with a large `max_attempts` from waiting hours; the jitter spreads out jobs that failed at the same moment (e.g. a dependency outage) so they do not all retry in the same instant and fail again together.
- Delays are whole microseconds (the precision of `timestamptz`), computed in integers, so a huge `attempts` cannot overflow and the stored `run_at` equals the one the caller computed.
- Randomness is injected: `delay(attempt, *, rng=None)` takes a `random.Random`, so tests (and anyone who needs reproducible schedules) pass a seeded one; the default is the `random` module's shared generator. The policy itself is a frozen dataclass with no state, so one instance can be shared by threads and stored per task. `retry_at(attempt, *, now=None, rng=None)` returns `now + delay(attempt)` with `now` checked like `claim`'s, so callers do not each assemble the time themselves.
- **Backend API:** `fail(job_id, error, *, retry_at=None)`. The caller computes `retry_at = backoff.retry_at(job.attempts, now=now)` and the backend stores it as `run_at` only if the job is requeued; `claim` already skips jobs with `run_at > now`, so nothing else changes and the claim index (D006) still applies. A job that goes DEAD keeps its `run_at`. `None` keeps today's behavior (due at once). A naive `retry_at` raises `ValueError` before anything is written (D008). On Postgres the choice between new and old `run_at` is made in the same `CASE` on `attempts` as the status, so it reads the row being updated, as D010 requires.
- `retry_at` is on the workers' clock, like `claim`'s `now` (D009), so a delay means the same thing to the worker that sets it and the worker that later claims the job.
- Choosing a policy per task belongs to the worker, which knows the task's registration; this PR provides the policy and the backend support, and the worker wiring is #31, which depends on the worker loop (#6).

**Alternatives:**
- *Equal jitter* (`ceiling/2 + uniform(0, ceiling/2)`) or *decorrelated jitter*: equal jitter guarantees a minimum wait but spreads retries over half the range; decorrelated jitter needs the previous delay, which we would have to store. Full jitter is the simplest of the three and spreads load the most; a retry can occasionally come almost at once, which `max_attempts` bounds.
- *No jitter* (pure exponential): jobs that failed together retry together, which keeps an overloaded dependency overloaded.
- *Pass a delay (`timedelta`) or the policy to `fail`, and let the backend add it to a clock:* the backend would need a `now` anyway (the database clock would mix clocks, D009), and a policy object in the backend would tie storage to scheduling. With `retry_at` the backend stores a time, the same way `enqueue` stores `run_at`.
- *Compute the backoff in SQL from the row's `attempts`:* uses the authoritative `attempts`, but `random()` in SQL cannot be seeded per test and the formula would exist twice (SQL and the in-memory backend). The caller's `attempts` is the one its own claim returned, so it is the right attempt number for this failure, and the status is still decided in SQL. One gap remains until #24: D010's guard is "the job is RUNNING", not "this worker owns the claim", so a worker whose claim was lost and re-claimed by another can still `fail` the job; it then also moves `run_at`, using its stale `attempts`. Once #24 adds a claim identity to the `WHERE`, such a `fail` matches nothing.
- *A separate `next_retry_at` column:* `run_at` already means "not claimable before", so a second column would duplicate it and need its own index.

**Consequences:** `fail` without `retry_at` behaves exactly as before, so existing callers keep working. After a retry, `run_at` no longer records when the job was first scheduled. Retries are spread over time, so a job's total time to DEAD is random; with the defaults and `max_attempts=3` it is at most 3 s of backoff. That is enough to spread out a burst of failures but not to ride out a real outage: waiting out an outage of several minutes needs a larger `base` or `max_attempts` (e.g. `base=5 s` and `max_attempts=8` allow up to about 10 min). #31 chooses the worker's default policy and should do so with this in mind. Covered by unit tests of the formula (doubling, cap, huge attempt, both ends of the range, seeded reproducibility, microsecond precision) and contract tests on both backends: a failed job is not claimable one microsecond before `retry_at` and is at `retry_at`; a backing-off job does not hold up later jobs in its queue; a DEAD job keeps `run_at`; a naive `retry_at` changes nothing. (PR #32)
