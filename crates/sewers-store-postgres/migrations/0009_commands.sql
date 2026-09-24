-- Commands for the scheduler driving a run, until it acknowledges them.
CREATE TABLE commands (
    id      BIGSERIAL PRIMARY KEY,
    run_id  TEXT        NOT NULL REFERENCES runs (run_id) ON DELETE CASCADE,
    command JSONB       NOT NULL,
    by_whom TEXT        NOT NULL,
    at      TIMESTAMPTZ NOT NULL
);
CREATE INDEX commands_run_idx ON commands (run_id, id);
