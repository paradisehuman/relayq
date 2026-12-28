CREATE TABLE jobs (
    id              bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    type            text        NOT NULL,
    payload         json        NOT NULL,
    state           text        NOT NULL DEFAULT 'pending'
                    CHECK (state IN ('pending', 'running', 'succeeded', 'dead')),
    attempt         integer     NOT NULL DEFAULT 0,
    max_attempts    integer     NOT NULL,
    timeout_ms      bigint      NOT NULL,
    fence           bigint      NOT NULL DEFAULT 0,
    run_at          timestamptz NOT NULL,
    lease_until     timestamptz,
    worker          text        NOT NULL DEFAULT '',
    last_error      text        NOT NULL DEFAULT '',
    idempotency_key text,
    created_at      timestamptz NOT NULL DEFAULT now(),
    started_at      timestamptz,
    finished_at     timestamptz
);

-- One partial index per state. Finished jobs leave the pending index, so claims
-- stay fast no matter how much history the table holds.
CREATE INDEX jobs_pending   ON jobs (run_at, id)   WHERE state = 'pending';
CREATE INDEX jobs_running   ON jobs (lease_until)  WHERE state = 'running';
CREATE INDEX jobs_succeeded ON jobs (finished_at)  WHERE state = 'succeeded';
CREATE INDEX jobs_dead      ON jobs (id)           WHERE state = 'dead';

CREATE UNIQUE INDEX jobs_idempotency_key ON jobs (idempotency_key)
    WHERE idempotency_key IS NOT NULL;
