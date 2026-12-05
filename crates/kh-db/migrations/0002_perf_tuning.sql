-- High-churn queue storage & autovacuum tuning:
-- leave 30% free space per heap page for updates and vacuum dead tuples
-- early so partial indexes stay tight.
ALTER TABLE jobs SET (
    fillfactor = 70,
    autovacuum_vacuum_scale_factor = 0.01,
    autovacuum_vacuum_threshold = 50,
    autovacuum_analyze_scale_factor = 0.01,
    autovacuum_vacuum_cost_delay = 0
);

-- Deterministic FIFO ordering using unique monotonic id instead of tie-prone created_at.
DROP INDEX IF EXISTS idx_jobs_poll;
CREATE INDEX idx_jobs_poll
ON jobs (run_at, id)
WHERE status = 'pending';

-- Functional partial index matching the reaper's COALESCE(heartbeat_at, claimed_at) predicate.
DROP INDEX IF EXISTS idx_jobs_reaper;
CREATE INDEX idx_jobs_reaper
ON jobs (COALESCE(heartbeat_at, claimed_at))
WHERE status = 'running';

-- Keep requeue_failed O(failed) even with millions of completed rows.
CREATE INDEX IF NOT EXISTS idx_jobs_failed
ON jobs (completed_at, id)
WHERE status = 'failed';
