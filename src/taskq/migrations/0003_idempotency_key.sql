-- Idempotency keys (DECISIONS.md D014).
-- idempotency_key: optional, chosen by the producer. At most one job per
--   (queue, idempotency_key) exists; enqueuing a second one returns the first.
--   A key is remembered for as long as its job's row exists, whatever the
--   job's status. NULL (no key) never conflicts.
-- The CHECK matches Job's validation (1 to 255 characters), so a raw INSERT
-- cannot store a key Job would reject on the way back out, and every key fits
-- in a btree index entry. Adding it reads the existing rows once (all NULL)
-- while the migration holds its lock on taskq_jobs.

ALTER TABLE taskq_jobs
    ADD COLUMN idempotency_key text
        CHECK (char_length(idempotency_key) BETWEEN 1 AND 255);

-- The uniqueness rule itself, and the index enqueue's ON CONFLICT names and
-- its read-back uses. Partial, so jobs without a key (most of them) are not in
-- it at all.
CREATE UNIQUE INDEX taskq_jobs_idempotency_key_idx
    ON taskq_jobs (queue, idempotency_key)
    WHERE idempotency_key IS NOT NULL;
