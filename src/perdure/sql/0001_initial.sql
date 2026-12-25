-- 0001_initial: the jobs table.
--
-- One row per job for its whole life. The row moves through these states:
--
--   queued -> running -> succeeded
--                     -> queued     (attempt failed, attempts left: retry at run_at)
--                     -> dead       (attempts used up, or the task raised NonRetryable)
--   queued -> cancelled
--   dead / cancelled -> queued      (manual retry)

CREATE TABLE perdure_jobs (
    id               bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    queue            text        NOT NULL DEFAULT 'default',
    task             text        NOT NULL,
    args             jsonb       NOT NULL DEFAULT '{}'::jsonb,
    state            text        NOT NULL DEFAULT 'queued',
    -- Higher priority runs first.
    priority         smallint    NOT NULL DEFAULT 0,
    -- Number of times the job has been claimed. It doubles as the fencing token:
    -- only the worker holding the lease for this exact attempt may finish the job.
    attempt          integer     NOT NULL DEFAULT 0,
    max_attempts     integer     NOT NULL DEFAULT 5,
    -- Earliest time the job may be claimed. Used for delayed jobs and retry backoff.
    run_at           timestamptz NOT NULL DEFAULT now(),
    idempotency_key  text,
    -- Lease: which worker is running the job, and until when it may keep it
    -- without sending a heartbeat.
    locked_by        text,
    lease_expires_at timestamptz,
    -- One entry per failed attempt: {"attempt", "at", "error", "traceback"}.
    errors           jsonb       NOT NULL DEFAULT '[]'::jsonb,
    created_at       timestamptz NOT NULL DEFAULT now(),
    started_at       timestamptz,
    finished_at      timestamptz,

    CONSTRAINT perdure_jobs_state_check
        CHECK (state IN ('queued', 'running', 'succeeded', 'dead', 'cancelled')),
    CONSTRAINT perdure_jobs_attempts_check
        CHECK (attempt >= 0 AND max_attempts >= 1),
    -- A job holds a lease exactly while it is running.
    CONSTRAINT perdure_jobs_lease_check
        CHECK (
            (state = 'running' AND locked_by IS NOT NULL AND lease_expires_at IS NOT NULL)
            OR (state <> 'running' AND locked_by IS NULL AND lease_expires_at IS NULL)
        )
);

-- Serves the claim query: the next runnable jobs of a queue, best first.
CREATE INDEX perdure_jobs_claim_idx
    ON perdure_jobs (queue, priority DESC, run_at, id)
    WHERE state = 'queued';

-- Serves the rescue query: running jobs whose lease has run out.
CREATE INDEX perdure_jobs_lease_idx
    ON perdure_jobs (lease_expires_at)
    WHERE state = 'running';

-- At most one job per idempotency key.
CREATE UNIQUE INDEX perdure_jobs_idempotency_idx
    ON perdure_jobs (idempotency_key)
    WHERE idempotency_key IS NOT NULL;
