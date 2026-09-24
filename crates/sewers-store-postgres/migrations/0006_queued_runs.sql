-- What created a run, which partition it is for, and when it left `queued`.
ALTER TABLE runs
    ADD COLUMN trigger       JSONB NOT NULL DEFAULT '{"kind": "manual"}',
    ADD COLUMN partition_key TEXT,
    ADD COLUMN started_at    TIMESTAMPTZ;
-- Every run so far started when it was created.
UPDATE runs SET started_at = created_at;

-- Unfinished runs now include queued ones; per DAG for start_queued_runs.
DROP INDEX runs_active_idx;
CREATE INDEX runs_active_idx ON runs (dag_name, created_at, run_id)
    WHERE state IN ('queued', 'running');
