-- Per-queue rate limits (DECISIONS.md D021, D026).
-- One row per rate-limited queue holds the token bucket's limit and its state.
-- A queue with no row has no limit, so unlimited queues are unchanged.
--   rate, burst  the limit (taskq.ratelimit.RateLimit): tokens per second, and
--                the bucket's size, a 32-bit integer like Job.priority.
--   tokens, last the bucket's state: how many tokens it held at `last`, on the
--                workers' clock (D009). taskq.ratelimit.refill adds what accrued
--                since; the claim stores tokens and last only when it takes a job.
-- The checks refuse what RateLimit refuses. NaN sorts above every number in
-- Postgres, so `< 'Infinity'` rejects it as well as infinity.
--
-- The table is new and the jobs table is untouched, so this migration takes no
-- lock that blocks claims, and workers on the previous release keep working.

CREATE TABLE taskq_rate_limits (
    queue  text             PRIMARY KEY,
    rate   double precision NOT NULL CHECK (rate > 0 AND rate < 'Infinity'),
    burst  integer          NOT NULL CHECK (burst >= 1),
    tokens double precision NOT NULL CHECK (tokens >= 0 AND tokens < 'Infinity'),
    last   timestamptz      NOT NULL
);
