-- Dead-letter index (DECISIONS.md D015).
-- list_dead asks for "the most recently died jobs":
--   WHERE status = 'dead' ORDER BY updated_at DESC, id LIMIT $n
-- The index is partial, like the claim and reap indexes (D006, D013): it holds
-- only DEAD rows, so it stays small however much succeeded history the table
-- keeps, and its column order matches the query, so Postgres reads the first
-- entries without sorting. A per-queue listing reads the same index and skips
-- other queues' rows.
-- updated_at is maintained by the backend's UPDATEs, not a trigger (D006).

CREATE INDEX taskq_jobs_dead_idx
    ON taskq_jobs (updated_at DESC, id)
    WHERE status = 'dead';
