-- At most one active (pending/leased/running) run per job, enforced by the database.
--
-- The promoter checks HasActiveRun and then calls CreateRun as two separate
-- statements, and leader election only makes it *likely* that a single scheduler is
-- promoting: during a failover the old leader can still be inside PromoteOnce when the
-- standby takes over. Without this index both could insert a run for the same job
-- (double-fire). With it, the losing insert fails with a unique violation, which
-- CreateRun maps to store.ErrActiveRunExists.
--
-- Retries (FailRun requeue) and lease reclaim reuse the same run row, so they are
-- unaffected; a recurring job already never has two active runs at once.
CREATE UNIQUE INDEX IF NOT EXISTS uniq_job_runs_one_active_per_job
    ON job_runs (job_id)
    WHERE status IN ('pending', 'leased', 'running');
