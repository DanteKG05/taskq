-- Claim identity and visibility timeout (DECISIONS.md D013).
-- claim_id: a fresh random id per claim; ack/fail must present it, so a worker
--   whose claim expired and was taken over cannot finish the newer claim.
-- locked_until: when the claim expires; reap() returns RUNNING jobs past it
--   to the queue. Both are set by claim and cleared when the job leaves RUNNING.
-- locked_until is on the workers' clock, like run_at (D009): it is the claim's
-- `now` plus the visibility timeout, computed by the worker, never now(). The
-- one-time backfill below uses a fixed instant, so it needs no clock at all.

ALTER TABLE taskq_jobs
    ADD COLUMN claim_id     uuid,
    ADD COLUMN locked_until timestamptz;

-- A job claimed before this migration has no claim_id, so no ack or fail can
-- match it any more; reaping is the only way out. Make it reapable by any
-- reap: 'epoch' (1970) is before every `now`. Not '-infinity', which psycopg
-- cannot load into a datetime. Stop workers older than this migration before
-- applying it: a job they claim afterwards gets no claim_id or locked_until,
-- so it can be neither finished nor reaped.
UPDATE taskq_jobs SET locked_until = 'epoch' WHERE status = 'running';

-- Reap index. The reaper asks for "running jobs whose claim has expired":
--   WHERE status = 'running' AND locked_until <= $1
-- Partial on running rows, like the claim index (D006), so it holds only jobs
-- in flight and stays small however much history the table keeps.
CREATE INDEX taskq_jobs_reap_idx
    ON taskq_jobs (locked_until)
    WHERE status = 'running';
