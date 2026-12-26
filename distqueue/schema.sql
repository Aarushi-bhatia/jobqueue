CREATE TABLE IF NOT EXISTS jobs (
    id           BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name         TEXT        NOT NULL,
    priority     INT         NOT NULL,           -- 0 high, 1 normal, 2 low
    max_attempts INT         NOT NULL,
    attempts     INT         NOT NULL DEFAULT 0,
    status       TEXT        NOT NULL DEFAULT 'pending'
                 CHECK (status IN ('pending', 'running', 'done', 'dead')),
    last_error   TEXT        NOT NULL DEFAULT '',
    run_at       TIMESTAMPTZ NOT NULL DEFAULT now(), -- do not start before this time
    lease_until  TIMESTAMPTZ                         -- a running job past this time was abandoned
);

-- The sweep looks for pending and running jobs every second. Leaving finished
-- jobs out of the index keeps it small as they pile up.
CREATE INDEX IF NOT EXISTS jobs_unfinished
    ON jobs (status, priority, id) WHERE status IN ('pending', 'running');
