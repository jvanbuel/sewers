-- Runs, their task instances, and content-addressed DAG snapshots.

CREATE TABLE runs (
    run_id     TEXT PRIMARY KEY,
    dag_name   TEXT        NOT NULL,
    dag_hash   TEXT        NOT NULL,
    state      TEXT        NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    ended_at   TIMESTAMPTZ
);

CREATE INDEX runs_created_at_idx ON runs (created_at);
-- The active-run "index" of the MetadataStore contract: finished runs are
-- never scanned to find the unfinished ones.
CREATE INDEX runs_active_idx ON runs (created_at) WHERE state = 'running';

CREATE TABLE dag_snapshots (
    hash TEXT PRIMARY KEY,
    spec JSONB NOT NULL
);

CREATE TABLE task_instances (
    run_id     TEXT    NOT NULL REFERENCES runs (run_id) ON DELETE CASCADE,
    task_id    TEXT    NOT NULL,
    state      TEXT    NOT NULL,
    try_number INTEGER NOT NULL,
    started_at TIMESTAMPTZ,
    ended_at   TIMESTAMPTZ,
    last_error TEXT,
    log_path   TEXT,
    PRIMARY KEY (run_id, task_id)
);
