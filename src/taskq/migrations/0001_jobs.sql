-- Jobs table: one row per job, mirroring taskq.job.Job (same defaults, so a
-- raw INSERT in the application's transaction gets the same job as Job(task=...)).
-- Applied by taskq.migrate inside a transaction; see DECISIONS.md D006.

CREATE TABLE taskq_jobs (
    id           uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
    queue        text        NOT NULL DEFAULT 'default',
    task         text        NOT NULL CHECK (task <> ''),
    payload      jsonb       NOT NULL DEFAULT '{}',
    status       text        NOT NULL DEFAULT 'queued'
                             CHECK (status IN ('queued', 'running', 'succeeded', 'dead')),
    attempts     integer     NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    max_attempts integer     NOT NULL DEFAULT 3 CHECK (max_attempts >= 1),
    last_error   text,
    run_at       timestamptz NOT NULL DEFAULT now(),
    created_at   timestamptz NOT NULL DEFAULT now(),
    updated_at   timestamptz NOT NULL DEFAULT now()
);

-- Claim index. A claim asks for "the oldest due queued job in queue Q":
--   WHERE queue = $1 AND status = 'queued' AND run_at <= $2
--   ORDER BY run_at, created_at LIMIT 1
-- The index is partial (only queued rows), so it stays small no matter how
-- many succeeded/dead jobs the table keeps, and its column order matches the
-- query, so Postgres can read the first matching entry without sorting.
CREATE INDEX taskq_jobs_claim_idx
    ON taskq_jobs (queue, run_at, created_at)
    WHERE status = 'queued';
