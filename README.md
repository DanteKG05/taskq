# taskq

A durable background job queue for Python, backed by Postgres. Think a small, readable Celery/Sidekiq: enqueue a job, and a pool of workers runs it with at-least-once delivery, retries with backoff, a dead-letter state for jobs that keep failing, per-queue rate limits, and Prometheus metrics.

## Status

🚧 **Milestones 0 to 5 are done**, and parts of 6 and 7. `python -m taskq worker` runs a pool of concurrent workers that requeues the jobs of crashed workers and shuts down gracefully. Done so far:

- **M0:** job lifecycle, in-memory reference backend, contract test suite.
- **M1:** `PostgresBackend` runs the full job lifecycle on Postgres: enqueuing (including inside your own transaction), claiming with `FOR UPDATE SKIP LOCKED` so concurrent workers never get the same job, and acking or failing jobs with retries up to `max_attempts` and then a dead state.
- **M2:** a task registry, a single-worker run loop, and `WorkerPool`: N worker threads on one queue plus a reaper thread, stopped by SIGINT/SIGTERM after the running jobs finish. `python -m taskq worker --registry myapp.tasks:registry` runs one.
- **M3:** a retry can be delayed with exponential backoff and jitter (`taskq.Backoff`). Every claim has a visibility timeout: `reap()` returns jobs whose worker died or overran it to the queue, and a worker that lost its claim can no longer ack or fail the job. The pool's reaper calls `reap()` on an interval, and the worker applies the backoff when a job fails, with a policy per task (see [Retries](#retries)). While a handler runs, the worker extends its job's claim (`extend_claim`), so a handler may take longer than the visibility timeout.
- **M4, idempotency keys:** enqueuing a job with a key its queue already has returns the existing job instead of adding a duplicate.
- **M4, dead letters:** `list_dead()` shows the jobs that ran out of attempts, newest first, and `redrive()` sends one back to the queue with a fresh set of attempts; `redrive_dead()` does the same for up to `limit` of them in one step.
- **M5, command line:** `python -m taskq enqueue` and `python -m taskq get` enqueue a job and look one up from a shell, printing it as JSON; `dead` lists the dead jobs, `redrive` sends one back to the queue and `redrive-dead` sends up to `--limit` of them back in one step; `stats` counts jobs by status, in total, for one queue or for each queue; `rate-limit set`, `show` and `clear` manage a queue's rate limit.
- **M5, HTTP API:** `taskq.api.create_app(backend, token=...)` is a FastAPI app with a health check and a readiness check, and job lookup, enqueue, listing of dead jobs, re-drive (one job or up to `limit` at once) and a queue's rate limit behind a bearer token (see [HTTP API](#http-api)).
- **M6, rate limits:** `set_rate_limit(queue, RateLimit(rate, burst))` caps how fast `claim` hands out a queue's jobs, in both backends, workers wait for the next token instead of polling past it, and `python -m taskq rate-limit` and `PUT /queues/{queue}/rate-limit` set, show and clear a limit without code (see [Rate limits](#rate-limits)).
- **M7, job counts for Prometheus:** the admin API's `GET /metrics` serves how many jobs each queue has in each status in the Prometheus text format, counted at most every ten seconds (see [Metrics for Prometheus](#metrics-for-prometheus)).
- **M7, how long the oldest due job has waited:** `python -m taskq stats` prints it as `oldest_due_age_seconds`, and `GET /metrics` serves it as `taskq_oldest_due_age_seconds{queue}`, the number to alert on (see [Queue statistics](#queue-statistics)).
- **M7, attempt metrics for Prometheus:** `python -m taskq worker --metrics-port 9100` serves the worker's attempt counts and handler durations at `GET /metrics` (see [Attempt metrics from a worker](#attempt-metrics-from-a-worker)).

Both backends pass the same contract test suite. See the [roadmap](#roadmap) and open issues.

## Why Postgres?

Most apps already run Postgres. Using it as the queue means one fewer system to operate, and jobs can be enqueued **in the same transaction** as the business data that created them. That rules out the "row committed but job lost" class of bugs. Workers claim jobs with `SELECT … FOR UPDATE SKIP LOCKED`, so many workers can pull from one table without blocking each other or double-claiming.

## Job lifecycle

```
QUEUED ──claim──▶ RUNNING ──ack──▶ SUCCEEDED
   ▲                 │
   └────retry────────┤ fail (due again after a backoff delay) or claim expired and reaped,
                     │ while attempts < max_attempts
                     └──────────▶ DEAD (dead-letter, inspectable, re-drivable)
```

A claim lasts for its visibility timeout (5 minutes by default). If the job is not acked or failed by then, `reap()` counts the lost run as a failed attempt and requeues it, so a crashed worker's job is not stuck forever. A `Worker` extends the claim every third of the timeout while its handler runs (`extend_claim`, [D047](DECISIONS.md)), so the timeout only has to cover a worker that died and a handler may run for hours. If the claim is lost anyway (the worker could not reach the database for a whole timeout, or a claim was driven by hand without extending it), the job can run twice; the first worker's late `ack`/`fail` is refused with `ClaimLostError`. A handler that hangs forever keeps extending its claim, so give your handlers their own time limits, and set `max_run_time` (`--max-run-time` on `taskq worker`) to bound the extending: once a handler has run that long its claim is no longer extended, runs out within one more visibility timeout, and the job may be reaped and retried like any other ([D048](DECISIONS.md)). The stuck handler is not interrupted (its thread stays busy until the process ends), and if it returns after the job was reaped its result is refused. The default is no limit; a limit below the visibility timeout is refused.

## Architecture

| Module | Responsibility |
|---|---|
| `taskq.job` | `Job` model and status enum. `Job` raises `ValueError` for a `task`, `queue` or `idempotency_key` that Postgres cannot store (a NUL or a lone surrogate), a `queue` over 255 characters or a `max_attempts` over 2147483647, so the in-memory backend accepts the same jobs ([D038](DECISIONS.md), [D043](DECISIONS.md)); `require_storable_queue` and `require_storable_text` apply the same character rule to the queue argument of the `Backend` methods that take no `Job` ([D044](DECISIONS.md)) |
| `taskq.backend` | `Backend` protocol, `ClaimResult`, `ClaimLostError`, `NotDeadError`, `oldest_due_ages` (the age of each queue's oldest due job, 0 where none is due), `InMemoryBackend` reference impl. Every method that takes a queue name without a `Job` raises `ValueError` for one Postgres cannot store ([D044](DECISIONS.md)) |
| `taskq.migrate` | Applies the SQL migrations in `taskq/migrations/` (jobs table, claim and reap indexes, idempotency-key and dead-letter indexes, priorities, rate-limit buckets) |
| `taskq.cli` | `python -m taskq`: `enqueue`, `get`, `dead`, `redrive` and `redrive-dead` commands, printing jobs as JSON (`taskq.job.job_to_dict`), `stats` (in total, for one queue or for each queue), `rate-limit set`, `show` and `clear`, and `worker`, which runs a pool until SIGINT or SIGTERM |
| `taskq.postgres` | `PostgresBackend`: `ping` for a readiness probe, enqueue (optionally in the caller's transaction, optionally idempotent), get, claim with `SKIP LOCKED`, ack and fail, extend a running claim, reap expired claims, list and re-drive dead jobs (one at a time or in bulk), per-queue rate limits, job counts per queue and status, age of the oldest due job |
| `taskq.retry` | `Backoff`: exponential backoff with full jitter and a cap, for the delay before a failed job is retried |
| `taskq.registry` | `TaskRegistry`: maps task names to handler functions, and optionally to a retry `Backoff` |
| `taskq.ratelimit` | `RateLimit` and the token-bucket arithmetic (`refill`, `try_take`, `advance`, `change_limit`, `token_due_at`) for per-queue rate limits: pure functions that both backends call from `claim` and `set_rate_limit`; `rate_limit_to_dict`, the JSON shape the command line and the API share |
| `taskq.worker` | `Worker`: the run loop (claim, run the handler while a heartbeat extends the claim, ack or fail with a retry delay, report the attempt); `AttemptResult` and the observer it is passed to |
| `taskq.heartbeat` | `ClaimHeartbeat`: a context manager that calls `Backend.extend_claim` on a thread at an interval while a handler runs, and what it does when an extend fails ([D047](DECISIONS.md)) |
| `taskq.metrics` | `AttemptMetrics`: an observer that counts attempts and sums handler durations per queue, task and outcome; `snapshot()` returns the totals as plain data |
| `taskq.metrics_server` | `MetricsServer`: serves an `AttemptMetrics` at `GET /metrics` from a thread, on the standard library's HTTP server; what `python -m taskq worker --metrics-port` starts |
| `taskq.prometheus` | Prometheus text exposition: `MetricFamily`, `Sample`, `render` (with the format's escaping), and `attempt_families`, which turns an `AttemptMetrics` snapshot into `taskq_attempts_total` and `taskq_attempt_duration_seconds`, `job_families`, which turns `Backend.stats()` into `taskq_jobs`, and `oldest_due_age_families`, which turns `taskq.backend.oldest_due_ages` into `taskq_oldest_due_age_seconds` |
| `taskq.pool` | `WorkerPool`: N workers on threads, a reaper thread that calls `reap()` periodically, and graceful shutdown |
| `taskq.api` | HTTP admin API (FastAPI, optional `api` extra): health and readiness checks, job lookup and enqueue, list and re-drive dead jobs (one at a time or in bulk), set, show and clear a queue's rate limit, job counts and the age of each queue's oldest due job at `GET /metrics`, with bearer-token authentication |

Every backend must pass the same contract tests in `tests/test_backend.py`. Design reasoning lives in [DECISIONS.md](DECISIONS.md).

## Roadmap

- [x] M0: Job model, backend contract, in-memory backend, CI
- [x] M1: Postgres backend with `SKIP LOCKED`, migrations, Docker Compose, CI service container
- [x] M2: Worker pool + task registry + graceful shutdown
- [x] M3: Retries with exponential backoff + jitter; visibility timeout / stuck-job reaper; claim heartbeats for long handlers (#35), a limit on how long a claim is extended (#134)
- [x] M4: Dead-letter inspection and re-drive (#30); idempotency keys (#37); bulk re-drive from Python (#45)
- [x] M5: Admin HTTP API (FastAPI) + CLI (`enqueue` and `get` done in #39; `dead` and `redrive` in #42; read-only API in #63; authentication in #65; enqueue in #66; dead jobs and re-drive in #67; rate limits in the CLI and the API in #79; queue statistics in the CLI in #55; `enqueue --priority` in #59; `stats --by-queue` in #90; bulk re-drive in the CLI and the API in #115; a readiness check, `GET /readyz`, in #120)
- [x] M6: Per-queue rate limiting and priorities (priorities done in #58; token-bucket arithmetic in `taskq.ratelimit` done in #61; enforced in `claim` in #60; setting a limit from the command line and the API in #79; workers that wait for the next token in #78)
- [ ] M7: Prometheus metrics, structured logging, load-test benchmarks (job counts per queue and status, `Backend.stats`, done in #43; how long the oldest due job has waited, `Backend.oldest_due_age`, in #81; a throughput benchmark, see [Benchmarks](#benchmarks), in #44; an observer the worker reports each attempt to, see [Observing attempts](#observing-attempts), in #48; `AttemptMetrics`, an in-process counter for it, in #56; structured logs from `python -m taskq worker`, see [Command line](#command-line), in #91; rendering them in the Prometheus text format, `taskq.prometheus`, in #99; serving job counts at `GET /metrics`, #95, the attempt metrics from a worker, `--metrics-port`, #96, and the age of the oldest due job in `stats` and `GET /metrics`, #103, are done; the monitoring guide is still open)

## Usage (so far)

```python
from datetime import timedelta

import psycopg
from taskq import Backoff, Job, NotDeadError, PostgresBackend
from taskq.migrate import migrate

url = "postgresql://taskq:taskq@localhost:5432/taskq"
with psycopg.connect(url) as conn:
    migrate(conn)  # creates taskq_jobs; safe to run repeatedly

backend = PostgresBackend(url)
backoff = Backoff()  # after failed attempt n, a random delay in [0, min(10 min, 1 s * 2**(n-1))]
job = backend.enqueue(Job(task="send_email", payload={"to": "a@example.com"}))

# Enqueue in your own transaction: the job only exists if the order commits.
with psycopg.connect(url) as conn, conn.transaction():
    conn.execute("INSERT INTO orders (id) VALUES (%s)", (42,))
    backend.enqueue(Job(task="send_receipt", payload={"order_id": 42}), conn=conn)

# Idempotent enqueue: at most one job per (queue, idempotency_key), for as long
# as that job exists. A retried request gets the first job back instead of a
# duplicate; the returned job's id tells you which happened.
receipt = Job(task="send_receipt", payload={"order_id": 42}, idempotency_key="receipt:42")
stored = backend.enqueue(receipt)
if stored.id != receipt.id:
    print("already enqueued:", stored.id, stored.status)

# Priorities: within a queue, a due job with a higher `priority` is claimed first
# (default 0, negative allowed). Equal priorities run oldest first. Priority is
# strict: a steady stream of high-priority jobs can keep lower ones waiting, so
# put work that must always progress on its own queue.
backend.enqueue(Job(task="send_password_reset", payload={"user": 7}, priority=10))
backend.enqueue(Job(task="send_newsletter", payload={"issue": 12}, priority=-5))

# Run jobs: register a handler per task name, then start a worker on a queue.
from taskq import TaskRegistry, Worker

registry = TaskRegistry()


@registry.task("send_email")  # the name stored in Job.task
def send_email(job: Job) -> None:
    mailer.send(to=job.payload["to"])  # raising fails the attempt; it is retried


worker = Worker(backend, registry, queue="default")
worker.run()  # until worker.stop() is called, e.g. from another thread
```

`Worker.run()` claims due jobs one at a time and acks each one whose handler returns. Handlers are regular (synchronous) functions. If the handler raises (or no handler is registered for the task), the job is failed with a one-line error summary and requeued until `max_attempts`, then marked DEAD. A failing handler never stops the loop. When no job is due it waits `idle_wait` seconds (default 0.5), or less if a rate limit's next token comes sooner, and tries again. Each attempt is logged once on the `taskq.worker` logger with `job_id`, `queue`, `task`, `attempt`, `outcome` and `duration_ms` (the handler's run time).

To run several workers on one queue, use `WorkerPool`. It starts the workers on threads, calls `backend.reap()` on a thread of its own every `reap_interval` seconds (default: a tenth of the visibility timeout), and `run()` returns after `stop()` once the jobs in progress have finished (or after `shutdown_timeout` seconds, returning `False`). Handlers run on several threads at once, so they must be thread-safe.

```python
from taskq import WorkerPool

pool = WorkerPool(backend, registry, queue="default", workers=4)
pool.run()  # blocks; pool.stop() (e.g. from a signal handler) shuts it down gracefully
```

### Observing attempts

To count or time attempts without parsing log records, give the worker or the pool an observer. It is called once per finished attempt with an `AttemptResult`: `job_id`, `queue`, `task`, `attempt`, `outcome`, `duration_ms` and `error`, the fields of the attempt's log record.

```python
import threading
from collections import Counter

from taskq import AttemptResult

outcomes: Counter[str] = Counter()
lock = threading.Lock()  # a pool calls the observer from all of its worker threads


def count(attempt: AttemptResult) -> None:
    with lock:
        outcomes[attempt.outcome] += 1


pool = WorkerPool(backend, registry, observer=count)
```

`AttemptMetrics` is such an observer, ready-made. It counts attempts and sums handler durations (in milliseconds) per queue, task and outcome, and is safe to share between a pool's threads:

```python
from taskq import AttemptMetrics

metrics = AttemptMetrics()
pool = WorkerPool(backend, registry, observer=metrics)
# ... while the pool runs, or after it has stopped:
for totals in metrics.snapshot():
    print(totals.queue, totals.task, totals.outcome, totals.attempts, totals.duration_ms)
```

`snapshot()` returns a sorted list of `AttemptTotals`, one for each combination seen so far. The numbers only grow and live in the process: a restart starts them from zero, and each process has its own ([D033](DECISIONS.md)).

The observer runs on the worker's thread after the job has been acked or failed, so keep it quick. If it raises an `Exception`, that is logged and the worker carries on; the job is unaffected. It reports what workers saw: a job that the reaper marks dead because its worker crashed is not reported ([D032](DECISIONS.md)).

`python -m taskq worker --metrics-port` serves them for you (see [Attempt metrics from a worker](#attempt-metrics-from-a-worker)). To get them in the Prometheus text format from your own code, render the snapshot:

```python
from taskq.prometheus import attempt_families, render

print(render(attempt_families(metrics.snapshot())))
```

After three successful `send_email` attempts on the `mail` queue that took 1.5 s together, it prints:

```
# HELP taskq_attempts_total Finished job attempts, by queue, task and outcome.
# TYPE taskq_attempts_total counter
taskq_attempts_total{queue="mail",task="send_email",outcome="succeeded"} 3
# HELP taskq_attempt_duration_seconds Time the handlers of finished attempts ran, in seconds, by queue, task and outcome.
# TYPE taskq_attempt_duration_seconds summary
taskq_attempt_duration_seconds_sum{queue="mail",task="send_email",outcome="succeeded"} 1.5
taskq_attempt_duration_seconds_count{queue="mail",task="send_email",outcome="succeeded"} 3
```

Label values are escaped as the format requires, so any queue or task name is safe. The metric and label names are an interface ([D036](DECISIONS.md)). `render` works on any `MetricFamily` objects, so a page can mix these with your own gauges; it returns text, which a server sends as UTF-8 with the content type `text/plain; version=0.0.4; charset=utf-8`.

### Retries

When a handler fails and the job has attempts left, the worker requeues it with a delay: exponential backoff with full jitter (`Backoff`, after attempt *n* a random wait of up to `base * 2**(n-1)`, at most `cap`). The default policy is 1 s base and 10 min cap. With the default `max_attempts=3` a failing job is dead within 3 s, which spreads out a burst of failures but does not outlast an outage. A task that calls something slow to recover says so where it is registered, and the job's `max_attempts` sets how many waits there are:

```python
from datetime import timedelta

from taskq import Backoff


# Waits of up to 30 s, 1 min, 2 min, 4 min and 8 min (15.5 min in all) between 6 attempts.
@registry.task("sync_crm", backoff=Backoff(base=timedelta(seconds=30)))
def sync_crm(job: Job) -> None:
    crm.push(job.payload)


backend.enqueue(Job(task="sync_crm", payload={"id": 7}, max_attempts=6))

# Tasks without their own policy use the worker's (the pool's takes the same argument):
worker = Worker(backend, registry, backoff=Backoff(base=timedelta(seconds=5)))
```

The log record for a retried attempt has a `retry_at` field with the time the job is next due (a record for a job that went dead has none). Jobs whose task has no registered handler use the worker's default policy.

You can also drive the lifecycle by hand with `claim`, `ack` and `fail`:

```python
# Take the first due job in a queue, highest priority then oldest (it is now RUNNING), or None if no due job
# is available right now. Safe to call from many threads and processes at once:
# each job goes to one caller. The claim expires after visibility_timeout.
claimed = backend.claim("default", visibility_timeout=timedelta(minutes=10))
# Finish it with ack() or fail(), passing the job claim() returned. `Worker`
# does this for you, with a backoff per task (see Retries above). Both raise
# ClaimLostError if the claim expired and the job was reaped. A handler that
# may outlive the timeout needs extend_claim(claimed, visibility_timeout=...)
# now and then (`Worker` calls it on a thread for you): it moves the expiry
# later, and raises ClaimLostError too if the claim is already gone.
if claimed is not None:
    try:
        handle(claimed)  # your code for claimed.task
    except Exception as exc:
        # Requeued if attempts remain, and not claimable again until retry_at;
        # otherwise DEAD. Without retry_at, a requeued job is due again at once.
        retry_at = backoff.retry_at(claimed.attempts)  # now + a random delay
        backend.fail(claimed, repr(exc), retry_at=retry_at)
    else:
        backend.ack(claimed)  # SUCCEEDED

# Periodically (`WorkerPool` does this for you): requeue, or mark DEAD, every
# job whose claim expired, e.g. because its worker crashed.
reaped = backend.reap()

# Dead letters: jobs that ran out of attempts stay DEAD with their last error.
# List them (newest first; one queue or all, at most `limit`), fix the cause,
# then re-drive: the job goes back to QUEUED, due at once, with attempts reset
# to 0 so it gets a full set of retries. `last_error` is kept as history.
dead_jobs = backend.list_dead("default", limit=20)
for dead in dead_jobs:
    print(dead.id, dead.task, dead.last_error)
for dead in dead_jobs:  # after fixing the cause; the list is a snapshot
    try:
        backend.redrive(dead.id)
    except NotDeadError:
        pass  # someone else re-drove it since the list was read

# Or, instead of that loop, after an outage: re-drive up to `limit` dead jobs,
# newest first, in one step, and get back how many. Try a few before the rest.
count = backend.redrive_dead("default", limit=10)
```

`redrive_dead` changes each job as `redrive` does, and concurrent calls never re-drive the same death twice ([D039](DECISIONS.md)). Without a queue it takes from all of them. A result below `limit`, even 0, does not prove that no dead job is left: Postgres skips jobs that another call has locked. Be careful with a loop that runs until it gets 0 while the cause is not fixed: jobs that die again are the newest, so it takes them again and again.

### Queue statistics

`stats()` counts jobs by status, per queue, for an operator or a dashboard:

```python
from taskq import JobStatus

for queue, counts in backend.stats().items():  # backend.stats("mail") for one queue
    print(queue, counts[JobStatus.QUEUED], counts[JobStatus.DEAD])
```

Every status is present, with 0 where a queue has no such job, and a queue with no jobs is not in the result (`backend.stats("mail")` is then `{}`). `QUEUED` includes jobs scheduled for later, such as retries waiting out their backoff. With `PostgresBackend` each call reads the whole jobs table, finished jobs included: on a 2-core machine, about 0.1 s at a million jobs and 0.6 s at five million, so cache the result or call it at most about once a minute, not on every request ([D029](DECISIONS.md)). The admin API's `GET /metrics` caches it for you, for ten seconds by default.

Counts say how much is waiting; `oldest_due_age()` says whether workers keep up, which makes it the number to alert on. From Python:

```python
age = backend.oldest_due_age("mail")  # a timedelta, or None if no job is due
if age is not None and age > timedelta(minutes=5):
    print(f"mail is falling behind: a job has been due for {age}")
```

It is `now - run_at` for the due, queued job with the earliest `run_at`, whatever its priority. Jobs scheduled for later do not count, so a retry's age starts at the end of its backoff. A job requeued by `reap` (or by `fail` without `retry_at`) keeps its old `run_at`, so after a worker dies the age includes the time the job sat with it, at least the visibility timeout: a threshold below that timeout can fire after a single crash. On a rate-limited queue the age grows while jobs wait for tokens. With `PostgresBackend` the cost grows with the number of different priorities among the queue's queued jobs, not with the number of jobs, so keep a queue to a handful of priority levels if you read this often: with a different priority on every job, it grows with the number of jobs ([D034](DECISIONS.md)).

From a shell, `python -m taskq stats` prints the same counts, added together over all queues unless `--queue` names one, and `--by-queue` prints them for each queue, each with the age of the oldest due job as `oldest_due_age_seconds` (see [Command line](#command-line)). The admin API's `GET /metrics` serves both numbers to Prometheus (see [Metrics for Prometheus](#metrics-for-prometheus)). To get the age for several queues from your own code, `taskq.backend.oldest_due_ages(backend, queues)` asks each one at the same instant and gives a zero age where none is due ([D046](DECISIONS.md)).

### Rate limits

A queue can cap how fast its jobs are handed to workers, for example because the service the handlers call allows 10 requests a second. The limit is a token bucket (`RateLimit`, [D021](DECISIONS.md)) kept with the queue, so it holds across all workers in all processes:

```python
from taskq import RateLimit

# At most 10 jobs a second on average, and at most 20 at once after a quiet spell.
backend.set_rate_limit("mail", RateLimit(rate=10, burst=20))
backend.get_rate_limit("mail")  # RateLimit(rate=10, burst=20)

backend.set_rate_limit("mail", None)  # lift the cap
```

Without writing code: `python -m taskq rate-limit set|show|clear` (see [Command line](#command-line)) and `PUT`, `GET` and `DELETE /queues/{queue}/rate-limit` (see [HTTP API](#http-api)); [D027](DECISIONS.md).

While the bucket is empty, `claim` returns `None` for that queue even though jobs are due; they stay queued and go out as tokens accrue. Details ([D026](DECISIONS.md)):

- A new limit starts with a full bucket: `burst` jobs can go out at once. Setting the same limit again, for instance whenever your application starts, does not refill it, and raising a limit does not top the bucket up; clearing a limit and setting one later does start full.
- Every claim costs one token, including the claim of a retried job and of a job whose first run was lost to an expired claim. Priorities still decide which due job goes first.
- A token is spent only when a job is returned, so polling an empty queue costs nothing.
- A `Worker` or `WorkerPool` waits for the next token when that is sooner than `idle_wait`, so it follows a limit at the default settings (measured up to 50 jobs a second on a local Postgres; far above that, the cost of each claim bounds throughput). It never sleeps longer than `idle_wait`, so it notices a raised or lifted limit.
- Claims on a limited queue take turns (the bucket is one database row). The workers of a pool also take turns waiting for the next token, so the number of refused claims does not grow with the number of workers; separate processes each ask on their own ([D028](DECISIONS.md)).
- If you claim by hand, `claim_or_next_token` returns the job, or the time the next token arrives: `result = backend.claim_or_next_token("mail")`, then `result.job` and `result.next_token_at` (None unless the bucket is empty).
- Run `python -m taskq.migrate` first: the buckets live in a new table.
- `set` is the same call as `set_rate_limit`, so a script or deploy step that sets its limits at every start is safe: setting the limit a queue already has keeps its tokens.

## Command line

With `DATABASE_URL` set and the tables migrated (`python -m taskq.migrate`), enqueue a job and look it up without writing Python. Both commands print the job as JSON (every field, UUIDs and timestamps as strings) on stdout:

```bash
export DATABASE_URL=postgresql://taskq:taskq@localhost:5432/taskq

python -m taskq enqueue send_email --payload '{"to": "a@example.com"}' \
    --queue mail --max-attempts 5 --priority 10 --idempotency-key welcome:42
python -m taskq get 3f0c8e1a-6d5b-4c58-9a57-1f2d0f6f7a10 | jq .status
```

`--payload` must be a JSON object (default `{}`). `--priority` (default 0, negative allowed, a 32-bit integer) sets the job's priority: within a queue, the higher one is claimed first ([D037](DECISIONS.md)). If the queue already has a job with the idempotency key, `enqueue` prints that job, says so on stderr, and still exits 0, so a retrying script is safe. `get` exits 1 if there is no such job; a usage error (including a priority that is not an integer or is out of range, a `--queue` over 255 characters, or a `--max-attempts` outside 1 to 2147483647) or a missing `DATABASE_URL` exits 2.

List the jobs that ran out of attempts and send one back to the queue, once the cause is fixed. `dead` prints a JSON array (newest first, `[]` if there are none) of every queue, or of `--queue`, at most `--limit` jobs (default 100, at least 1). `redrive` prints the re-driven job: `queued`, due at once, with `attempts` back to 0 and `last_error` kept:

```bash
python -m taskq dead --queue mail --limit 20 | jq -r '.[] | "\(.id) \(.task) \(.last_error)"'
python -m taskq redrive 3f0c8e1a-6d5b-4c58-9a57-1f2d0f6f7a10
```

`redrive` exits 1 with `no job <id>` if the id is unknown, and with `job <id> is not dead (status is now …)` if the job is not dead, for example because another operator re-drove it after you listed it. Neither changes anything. A usage error exits 2, as for `get`.

After an outage, `redrive-dead` sends up to `--limit` dead jobs (default 100, the newest first, of `--queue` or of every queue) back to the queue in one step and prints how many it re-drove, as `{"redriven": N}`. Each job is changed as `redrive` changes it, and several calls at once never re-drive the same death twice ([D039](DECISIONS.md)). Try a few before the rest:

```bash
python -m taskq redrive-dead --queue mail --limit 10   # {"redriven": 10}
python -m taskq redrive-dead --queue mail              # the next up to 100
```

A result below `--limit`, even 0, does not prove that no dead job is left: Postgres skips jobs that another call has locked, so run `dead` to check. Do not loop on it until it prints 0 while the cause is not fixed: jobs that die again are the newest, so each round takes them again ([D039](DECISIONS.md), [D042](DECISIONS.md)). `--limit` is checked like `dead --limit`; exit codes are as for `dead`.

Count the jobs by status, for one queue or, without `--queue`, all queues added together. The output is one JSON object with a key for every status, 0 included, and `oldest_due_age_seconds`, how long the oldest due job has waited ([D046](DECISIONS.md)):

```bash
python -m taskq stats --queue mail   # {"queued": 3, "running": 1, "succeeded": 40, "dead": 0, "oldest_due_age_seconds": 12.5}, indented
python -m taskq stats | jq .dead     # dead jobs across all queues
python -m taskq stats | jq '.oldest_due_age_seconds > 300'   # has any queue waited over five minutes?
```

`oldest_due_age_seconds` is a number of seconds, `0.0` when no job is due (all running, scheduled for later, finished or dead, or no jobs at all), and the longest wait over all queues, not a sum, when there is no `--queue`. It counts from `run_at` and reads like `oldest_due_age()` ([Queue statistics](#queue-statistics)). The command asks for it once per queue that has jobs, after counting. The four counts keep their names and order; the age comes after them.

As for `stats()`, `queued` includes jobs that are not due yet, such as retries waiting out their backoff, and `running` includes jobs whose claim has expired but that have not been reaped. A queue with no jobs, including a misspelled name, prints all zeros and exits 0. Each call reads the whole jobs table, so do not run it in a tight loop (see [Queue statistics](#queue-statistics); [D030](DECISIONS.md)).

When the total is not what you need, for example a large `queued` and no idea which queue is behind it, `--by-queue` prints one such object for each queue that has jobs, keyed by queue name and listed in name order, with every status in each, and that queue's own `oldest_due_age_seconds`. Without any job it prints `{}`, since taskq keeps no list of queues. It cannot be combined with `--queue` (exit 2), and it reads the table once, like the total, then probes once per queue for the age ([D040](DECISIONS.md), [D046](DECISIONS.md)):

```bash
python -m taskq stats --by-queue | jq 'to_entries[] | select(.value.dead > 0) | .key'  # queues with dead jobs
python -m taskq stats --by-queue | jq -r 'to_entries | max_by(.value.queued) // empty | .key'   # the longest backlog
```

Cap how fast a queue's jobs are handed to workers (see [Rate limits](#rate-limits)), look at the cap, and lift it. All three print `{"queue", "rate", "burst"}` as JSON, with `rate` and `burst` null after `clear`:

```bash
python -m taskq rate-limit set mail --rate 10 --burst 20   # prints the limit as JSON
python -m taskq rate-limit show mail | jq .rate
python -m taskq rate-limit clear mail
```

`--rate` is jobs per second (a decimal number above 0, such as `0.5` for one job every two seconds) and `--burst` the most jobs that can go out at once (1 to 2147483647). Setting the limit a queue already has does not refill its bucket, and a replaced limit keeps its tokens ([D026](DECISIONS.md)). `show` exits 1 with `queue '…' has no rate limit` if there is none; `clear` succeeds either way, so it can be run again. A usage error, including a rate or burst `RateLimit` refuses, exits 2 and changes nothing.

Run a worker process from the shell. `--registry` names a `TaskRegistry` as `module:attribute`, imported from the current directory or the Python path:

```bash
python -m taskq worker --registry myapp.tasks:registry --queue mail --workers 8
```

On SIGINT or SIGTERM it stops claiming jobs, lets the running ones finish (up to `--shutdown-timeout`, default 30 s) and exits 0. A second signal aborts at once (Ctrl-C raises `KeyboardInterrupt`, SIGTERM ends the process) without those exit codes. It exits 1 if jobs were still running at the timeout (they stay RUNNING until their claims expire and are reaped). Other options: `--visibility-timeout`, `--max-run-time` (how long a handler's claim may be extended, default no limit; at least the visibility timeout) and `--reap-interval` (seconds), and `--metrics-port` (see [Attempt metrics from a worker](#attempt-metrics-from-a-worker)). It uses `DATABASE_URL`, and the tables must exist (`python -m taskq.migrate`).

The worker logs INFO and above to stderr, with each record's fields. By default they follow the message as `key=value`, for reading by eye: a value is quoted, as a JSON string, if it is empty or has spaces, double quotes, `=` or non-printing characters. `--log-format json` writes one JSON object per line instead, for anything that parses the logs (both shown for a job that succeeded; `text` times are local, `json` times are UTC):

```
2026-12-12 04:17:17,651 INFO taskq.worker: job attempt finished: succeeded job_id=3f0c8e1a-6d5b-4c58-9a57-1f2d0f6f7a10 queue=mail task=send_email attempt=1 outcome=succeeded duration_ms=12.5
```

```json
{"timestamp": "2026-12-12T04:17:17.651+00:00", "level": "INFO", "logger": "taskq.worker", "message": "job attempt finished: succeeded", "job_id": "3f0c8e1a-6d5b-4c58-9a57-1f2d0f6f7a10", "queue": "mail", "task": "send_email", "attempt": 1, "outcome": "succeeded", "duration_ms": 12.5}
```

A traceback is the JSON object's `exception` string; in the text format its lines are indented under the record. Fields your handlers pass with `extra=` are printed the same way. The command's own `warning:` and `error:` messages, also on stderr, stay plain text. If importing the `--registry` module configures the root logger, that configuration is used instead and `--log-format` is reported as ignored. The library itself installs no handlers ([D035](DECISIONS.md)).

### Attempt metrics from a worker

Attempt counts and handler durations are kept in the worker process, so the worker serves them. With `--metrics-port`, `python -m taskq worker` also listens on that port and answers `GET /metrics` with the totals its pool has seen, in the Prometheus text format ([D045](DECISIONS.md)):

```bash
python -m taskq worker --registry myapp.tasks:registry --metrics-port 9100
curl http://127.0.0.1:9100/metrics
```

```
# HELP taskq_attempts_total Finished job attempts, by queue, task and outcome.
# TYPE taskq_attempts_total counter
taskq_attempts_total{queue="default",task="send_email",outcome="succeeded"} 3
# HELP taskq_attempt_duration_seconds Time the handlers of finished attempts ran, in seconds, by queue, task and outcome.
# TYPE taskq_attempt_duration_seconds summary
taskq_attempt_duration_seconds_sum{queue="default",task="send_email",outcome="succeeded"} 1.5
taskq_attempt_duration_seconds_count{queue="default",task="send_email",outcome="succeeded"} 3
```

`outcome` is `succeeded`, `retrying`, `dead` or `claim_lost`; `rate(taskq_attempt_duration_seconds_sum[5m]) / rate(taskq_attempt_duration_seconds_count[5m])` is the mean handler time. The job counts per status come from the admin API's `GET /metrics` instead ([Metrics for Prometheus](#metrics-for-prometheus)).

- **Off by default, and open to whoever can reach it.** The endpoint has no authentication and shows the names of your queues and tasks, so it listens on `127.0.0.1` only. `--metrics-host 0.0.0.0` (or an address of one interface) makes it reachable from other machines: do that only on a network that Prometheus alone can reach, or put a proxy in front. `--metrics-host` needs `--metrics-port`, and a host that is an IPv6 address is not supported.
- **Port `0` picks a free port** and the worker logs it (`metrics server listening host=… port=…`). A port that is already taken (another worker on the same machine, say: give each its own) or that you may not use makes the command print one `error:` line and exit 1 before it claims a job.
- **The numbers belong to this process.** They start from zero when it restarts, which `rate()` copes with, and each worker process needs its own scrape target. An attempt whose worker died is not counted ([D032](DECISIONS.md)). The endpoint stays up while the pool finishes its running jobs after a signal, and goes away when the command exits.

```yaml
scrape_configs:
  - job_name: taskq-worker
    static_configs:
      - targets: ["127.0.0.1:9100"]
```

## HTTP API

A small admin API over a backend, for looking up, enqueuing and re-driving jobs, setting a queue's rate limit and scraping job counts without database access. It needs the optional `api` extra (FastAPI) and an ASGI server of your choice, here uvicorn. With the Postgres backend, as below, `DATABASE_URL` must be set and the tables migrated (`python -m taskq.migrate`):

```bash
pip install -e ".[api]" uvicorn   # from a checkout of this repository
export DATABASE_URL=postgresql://taskq:taskq@localhost:5432/taskq
python -m taskq.migrate
```

```python
# admin.py
import os

from taskq import PostgresBackend
from taskq.api import create_app

app = create_app(
    PostgresBackend(os.environ["DATABASE_URL"]),
    token=os.environ["TASKQ_API_TOKEN"],  # unset: the app does not start
)
```

```bash
export TASKQ_API_TOKEN=$(python -c "import secrets; print(secrets.token_urlsafe(32))")
echo "$TASKQ_API_TOKEN"   # clients need this value
uvicorn admin:app --host 127.0.0.1 --port 8000
```

Then, in another shell, set `TASKQ_API_TOKEN` to the printed value and:

```bash
curl http://127.0.0.1:8000/healthz       # {"status":"ok"}, no token needed
curl -H "Authorization: Bearer $TASKQ_API_TOKEN" http://127.0.0.1:8000/readyz   # {"status":"ready"}
curl -H "Authorization: Bearer $TASKQ_API_TOKEN" \
    http://127.0.0.1:8000/jobs/3f0c8e1a-6d5b-4c58-9a57-1f2d0f6f7a10
curl -H "Authorization: Bearer $TASKQ_API_TOKEN" -H "Content-Type: application/json" \
    -d '{"task": "send_email", "payload": {"to": "a@example.com"}, "idempotency_key": "welcome:42"}' \
    http://127.0.0.1:8000/jobs
curl -H "Authorization: Bearer $TASKQ_API_TOKEN" "http://127.0.0.1:8000/jobs/dead?queue=mail&limit=20"
curl -X POST -H "Authorization: Bearer $TASKQ_API_TOKEN" \
    http://127.0.0.1:8000/jobs/3f0c8e1a-6d5b-4c58-9a57-1f2d0f6f7a10/redrive
curl -X PUT -H "Authorization: Bearer $TASKQ_API_TOKEN" -H "Content-Type: application/json" \
    -d '{"rate": 10, "burst": 20}' http://127.0.0.1:8000/queues/mail/rate-limit
curl -H "Authorization: Bearer $TASKQ_API_TOKEN" http://127.0.0.1:8000/metrics
```

| Request | Response |
|---|---|
| `GET /healthz` | 200 `{"status": "ok"}`. The process is serving requests; the database is not checked. |
| `GET /readyz` | 200 `{"status": "ready"}` if the backend can be reached, 503 `{"status": "unavailable"}` if not (the cause is in the server's log, not in the response). Needs the token; see [Health and readiness](#health-and-readiness). |
| `GET /jobs/{id}` | 200 with the job, the same fields as `python -m taskq get`; 404 `{"detail": "no job <id>"}` if there is none; 422 if the id is not a UUID. |
| `POST /jobs` | 201 with the job it added; 200 with the stored job, and nothing added, if the queue already has one with that `idempotency_key`; 422 if the body is not a valid job. |
| `GET /jobs/dead` | 200 with a JSON array of the dead jobs, newest first (`[]` if none), each the same fields as `python -m taskq get`. Optional `?queue=` (one queue; leave it out for every queue, an empty value names the queue `""`) and `?limit=` (1 to 1000, default 100); 422 for anything else. |
| `POST /jobs/{id}/redrive` | (`POST /jobs/dead/redrive` below is the bulk route, not an id.) 200 with the job, now `queued`, due at once, `attempts` back to 0 and `last_error` kept; 404 `{"detail": "no job <id>"}` if there is none; 409 `{"detail": "…"}` if the job is not dead; 422 if the id is not a UUID. Takes no body. |
| `POST /jobs/dead/redrive` | 200 `{"redriven": N}` after sending up to `?limit=` dead jobs, newest first, back to the queue in one step. Optional `?queue=` and `?limit=` (1 to 1000, default 100), checked exactly as for `GET /jobs/dead`; 422 for anything else, and nothing changes. Takes no body. |
| `PUT /queues/{queue}/rate-limit` | Body `{"rate": 10, "burst": 20}`. 200 `{"queue": "mail", "rate": 10.0, "burst": 20}`, the limit the queue now has; 422 for a rate or burst `RateLimit` refuses (a rate above 0 and finite, a burst from 1 to 2147483647, both numbers, no other fields). |
| `GET /queues/{queue}/rate-limit` | 200 in the same shape; 404 `{"detail": "queue 'mail' has no rate limit"}` if there is none. |
| `DELETE /queues/{queue}/rate-limit` | 204 with no body, also if the queue had no limit. |
| `GET /metrics` | 200 with `taskq_jobs{queue="…",status="…"}`, one gauge per queue and status, and `taskq_oldest_due_age_seconds{queue="…"}`, in the Prometheus text format (`text/plain; version=0.0.4`); see [Metrics for Prometheus](#metrics-for-prometheus). |

`GET /jobs/dead` is the API's `python -m taskq dead`, `POST /jobs/{id}/redrive` its `redrive` and `POST /jobs/dead/redrive` its `redrive-dead`, with the same effect (D015, D039). The list is a snapshot: a job in it can be re-driven by someone else before you act, and `redrive` then answers 409. Of several requests to re-drive one job, exactly one gets 200 and the others 409, so a client that retries after a timeout and sees a 409 should `GET /jobs/{id}` to find out whether the job is now queued. The list shows each job's payload and last error, and a re-driven task runs again (delivery is at-least-once), so it must tolerate that.

`POST /jobs/dead/redrive` re-drives up to `limit` jobs in one request, so a single call can make 1000 failed jobs run again. A `redriven` below `limit`, even 0, does not prove that no dead job is left (Postgres skips jobs that another call has locked; [D039](DECISIONS.md)), and a client that repeats the call until it returns 0 while the cause is not fixed takes the jobs that died again each time. Like `POST /jobs/{id}/redrive` it takes no body, so a cross-site form post can make the request. With a token nothing can: a page on another site cannot send the `Authorization` header. With `allow_unauthenticated=True`, nothing in taskq protects the route, and the proxy that authenticates callers must also refuse cross-site requests ([D042](DECISIONS.md)).

The rate-limit routes are `set_rate_limit`, `get_rate_limit` and `set_rate_limit(queue, None)` with the semantics of [D026](DECISIONS.md): a limit replaced by the same one keeps its tokens, a limit set after a `DELETE` starts full. A queue name may contain `/` or other characters if the client escapes them as for any URL path (`/queues/tenant%2F42/rate-limit` or `/queues/tenant/42/rate-limit`), is at most 255 characters, and may not contain NUL (422). Whoever holds the token can slow a queue to a crawl or lift its limit, so it is as much an operator's power as re-driving.

`POST /jobs` takes a JSON object, sent with `Content-Type: application/json`:

| Field | Type | Default | Limits |
|---|---|---|---|
| `task` | string | required | not empty |
| `queue` | string | `"default"` | at most 255 characters |
| `payload` | object | `{}` | at most 100 levels of objects and arrays; finite numbers |
| `max_attempts` | integer | 3 | 1 to 2147483647 |
| `priority` | integer | 0 | -2147483648 to 2147483647 |
| `idempotency_key` | string or null | null | 1 to 255 characters |

Values are not converted (`"3"` is not 3), unknown fields are refused, and no string may contain NUL or a lone surrogate. A 422 lists what is wrong as `{"detail": [{"type": ..., "loc": [...], "msg": ...}]}` and nothing is stored. It does not include the rejected value, though `loc` names an unknown field as you sent it. A body sent without `Content-Type: application/json` (what `curl -d` does by default) is a 422 saying the input should be a valid dictionary or object. A body that cannot be decoded at all (not UTF-8, say) is a 400. This 422 shape applies to every route of the app, including ones you add.

A client that may retry a request (after a timeout, for example) should send an `idempotency_key`: without one, every request adds a job. taskq does not check that a worker has a handler for `task`, and does not limit the size of a body; set that limit in the server or proxy in front of it.

If the backend fails (for example the database is down), the response is a 500 and the cause is in the server's log. The OpenAPI schema is at `/openapi.json` (it needs the token too, and does not describe the authentication); the interactive docs pages are turned off.

### Health and readiness

The two probes answer different questions, so an orchestrator can treat them differently ([D050](DECISIONS.md)):

- `GET /healthz` is **liveness**: the process is up and serving. It never asks the database, so a database outage does not fail it and a supervisor does not restart healthy processes for it. It needs no token.
- `GET /readyz` is **readiness**: the backend can be reached, so route traffic here or hold it back. It asks `backend.ping()` on every request: with `PostgresBackend`, a new connection (login included) and `SELECT 1`. It checks that the database answers, not that the tables exist or that workers are running.

A hung database cannot hold the probe for long: connecting (login included) and the query are each limited to `ping_timeout` seconds (`PostgresBackend(url, ping_timeout=3)`, a whole number from 1 to 3600; libpq never waits less than 2 s to connect), also for a server that logs in and then stops answering. With the default, `/readyz` gives up after about 6 s, and a connection string naming several hosts waits that long to connect to each. Name resolution is not bounded by libpq; give `hostaddr` in the connection string if your DNS can hang. While it waits, the request holds one of the server's worker threads, so keep the probe interval above that time and the probe's own timeout above the bound (`max(2, ping_timeout) + ping_timeout`). `/healthz` stays 200 meanwhile, also if every worker thread is busy.

`/readyz` needs the bearer token like every route except `/healthz`: without it, anyone who can reach the port could open a database connection per request and learn when the database is down. Send the token from the probe, for example in Kubernetes (`httpHeaders` takes a literal value, not a reference to a Secret, so generate the manifest from your secret store rather than committing the token):

```yaml
readinessProbe:
  httpGet:
    path: /readyz
    port: 8000
    httpHeaders:
      - name: Authorization
        value: Bearer <the token>
  periodSeconds: 10
  timeoutSeconds: 8   # above the 6 s bound of the default ping_timeout=3
livenessProbe:
  httpGet: {path: /healthz, port: 8000}
```

A probe that cannot send a header can use `/healthz` alone, or `allow_unauthenticated=True` behind a proxy that authenticates (which then also exposes `/readyz` to whoever passes the proxy). From Python, `backend.ping()` returns `None` if the storage can be reached and raises (`psycopg.OperationalError` on Postgres) if not; `InMemoryBackend.ping()` does nothing.

### Metrics for Prometheus

`GET /metrics` returns one gauge per queue and status, and one per queue for how long its oldest due job has waited, in the Prometheus text format ([D041](DECISIONS.md), [D046](DECISIONS.md)):

```
# HELP taskq_jobs Jobs by queue and status, as of the last count.
# TYPE taskq_jobs gauge
taskq_jobs{queue="mail",status="queued"} 3
taskq_jobs{queue="mail",status="running"} 1
taskq_jobs{queue="mail",status="succeeded"} 120
taskq_jobs{queue="mail",status="dead"} 0
# HELP taskq_oldest_due_age_seconds Seconds the oldest due job of the queue has been due, as of the last count; 0 if none is due.
# TYPE taskq_oldest_due_age_seconds gauge
taskq_oldest_due_age_seconds{queue="mail"} 12.5
```

It needs the bearer token like every route except `/healthz`. A Prometheus scrape job sends it with `authorization`, here from a file that holds only the token, the same value as `TASKQ_API_TOKEN` above:

```yaml
scrape_configs:
  - job_name: taskq-admin
    metrics_path: /metrics
    authorization:
      type: Bearer
      credentials_file: /etc/prometheus/taskq-token
    static_configs:
      - targets: ["127.0.0.1:8000"]
```

- **A queue with no jobs has no series.** `stats()` lists only queues that have a job, so when the last job of a queue is deleted its series disappear, and a queue that never had one never appears. To alert on a metric that stops coming, use `absent()`. A queue's four statuses are always all there, zeros included.
- **`taskq_oldest_due_age_seconds` is the number to alert on.** It is how long the queue's oldest due job has been due, so it says whether workers keep up where the counts only say how much is waiting. It is `0.0`, not missing, for a queue that has jobs but none due. It counts from `run_at`: after a worker dies, a requeued job's age includes the time it sat with that worker, at least the visibility timeout, so a threshold below the timeout can fire after one crash, and on a rate-limited queue it grows while jobs wait for tokens (see [Queue statistics](#queue-statistics), [D034](DECISIONS.md)).
- **The counts and ages are up to ten seconds old.** Counting reads the whole jobs table (0.6 s at five million jobs, [D029](DECISIONS.md)), so the API counts at most once every `stats_cache_seconds` (default 10; 0 counts on every scrape) and serves that count to every scrape in between, counting once when several arrive together. The ages are read in the same refresh, one cheap query for each queue the count listed, so an age is too small by up to that interval for a job that went on waiting. The refresh takes one round trip for the count and one for each queue, and scrapes that arrive meanwhile wait for all of them, so with very many queues keep the scrape timeout above that time ([D046](DECISIONS.md)). Give an alert a `for:` longer than that and than your scrape interval. A failed count is not replaced by an old one: the scrape fails (HTTP 500) and Prometheus sets `up` to 0. Every API process keeps its own count. Scrapes that wait for a slow count each hold one of the server's worker threads, which every other route shares, so keep the scrape interval and timeout sensible.
- **They are gauges.** `succeeded` goes down if you delete finished jobs and `dead` goes down when you re-drive them, so do not apply `rate()` to them. Series are five per queue that has a job (four counts and the age): a queue per tenant means a series per tenant.
- With `allow_unauthenticated=True` the page is as open as the rest of the API, and shows every queue's name.
- **Attempts are not here.** How many attempts succeeded or failed, and how long handlers ran, is known only to the worker processes; they serve it themselves (see [Attempt metrics from a worker](#attempt-metrics-from-a-worker)).

```python
app = create_app(backend, token=token, stats_cache_seconds=30)  # count every 30 s at most
```

### Authentication

Every request except `GET /healthz` must send `Authorization: Bearer <token>` with the token given to `create_app`; anything else gets 401 `{"detail": "missing or invalid bearer token"}` without the backend being asked, whether or not the path exists. The check runs before routing, so routes you add to the returned app are covered too.

`create_app` needs exactly one of `token=` (printable ASCII, no spaces; use a long random one) and `allow_unauthenticated=True`, and raises `ValueError` otherwise, so a forgotten setting stops the application instead of opening it. Use `allow_unauthenticated=True` only when something in front of the app authenticates, such as a reverse proxy, and nothing can reach the app around it: anyone who does can read every job, including its payload and last error, enqueue any task with any payload for your workers to run, and make dead jobs run again. If that proxy authenticates browsers with cookies, it is also responsible for cross-site request protection; the API itself only refuses a body that is not declared as JSON, which covers `POST /jobs` but not `POST /jobs/{id}/redrive`, which takes no body.

The one token grants everything the API can do. It is sent with each request, so use HTTPS (for example from a reverse proxy) whenever traffic leaves the machine. To change it, restart the application with the new value. taskq does not limit or log failed attempts; your ASGI server's access log, if on, shows the 401s.

## Benchmarks

```bash
export DATABASE_URL=postgresql://taskq:taskq@localhost:5432/taskq
python benchmarks/throughput.py --jobs 3000 --workers 4
```

The script prints one JSON object: throughput and p50/p95/p99 latency of enqueue, claim and ack, and the cost of a claim behind higher-priority jobs that are not due yet (`--future-jobs`, 200,000 by default; 0 skips it). It exits non-zero unless every job succeeded after exactly one claim.

It works in scratch schemas named `taskq_bench_*` that it creates (the role needs `CREATE` on the database) and drops afterwards. A run killed by SIGTERM or SIGKILL leaves its schema behind; remove it with `DROP SCHEMA <name> CASCADE`.

One run with `--jobs 3000 --workers 4`, on a 2-vCPU Intel Xeon (2.3 GHz) cloud VM with Postgres 16.15 on the same machine, over TCP with SCRAM password authentication:

| | jobs/s | p50 | p95 | p99 |
|---|---|---|---|---|
| enqueue (one thread) | 114 | 8.4 ms | 12.1 ms | 13.6 ms |
| claim (4 threads) | 89 | 23 ms | 34 ms | 41 ms |
| ack (the same 4 threads) | 89 | 21 ms | 31 ms | 38 ms |

Each thread claims and acks in one loop, so both of those jobs/s figures are the rate at which the queue drained. These numbers are indicative only: a small shared machine and no-op jobs, and other runs with the same settings drained 74 to 96 jobs/s.

Connecting is most of the cost. With `--workers 1` a claim took 12 ms (p50) and opening a connection alone took 8 ms: `PostgresBackend` connects for every operation. Measuring what a pool would save is [#21](https://github.com/DanteKG05/taskq/issues/21).

In the 4-worker run, a claim on a queue with 200,000 jobs of priority 10 due tomorrow and 10 due jobs of priority 0 read 1,210 shared buffers to find its job and took 5.4 ms in the database, against 5 buffers and 0.06 ms when all the jobs have one priority.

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
