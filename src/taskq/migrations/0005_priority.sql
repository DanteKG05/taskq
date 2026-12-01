-- Job priorities (DECISIONS.md D020).
-- priority: higher runs first within a queue. A 32-bit integer, the range
--   Job accepts (taskq.job.MIN_PRIORITY .. MAX_PRIORITY). Jobs that exist
--   already, and rows inserted without a priority, get 0, so they keep their
--   place relative to each other. Adding a column with a constant default
--   rewrites nothing.
--
-- The claim index changes with the order claim asks for. A claim is now
--   WHERE queue = $1 AND status = 'queued' AND run_at <= $2
--   ORDER BY priority DESC, run_at, created_at LIMIT 1
-- and the index's column order matches that ORDER BY after the equality on
-- queue, so Postgres still reads the first matching entry without sorting
-- (D006). Still partial on queued rows. The index keeps its name, so code and
-- tests that name it need no change.
--
-- ALTER TABLE takes an exclusive lock on taskq_jobs that blocks reads and
-- writes until the migration's transaction commits, so it is held while the
-- new index is built (a migration runs in one transaction, so it cannot use
-- CREATE INDEX CONCURRENTLY). Apply it while workers are stopped or traffic
-- is low. Workers running the previous release between this migration and
-- their upgrade still claim correctly, in (run_at, created_at) order, but
-- with a Sort over the queue's due jobs instead of an index read.

ALTER TABLE taskq_jobs
    ADD COLUMN priority integer NOT NULL DEFAULT 0;

DROP INDEX taskq_jobs_claim_idx;

CREATE INDEX taskq_jobs_claim_idx
    ON taskq_jobs (queue, priority DESC, run_at, created_at)
    WHERE status = 'queued';
