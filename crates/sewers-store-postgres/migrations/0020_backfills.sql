-- What each backfill was asked for, queued and skipped (the whole record
-- as JSON); its runs carry its id in their trigger.
CREATE TABLE backfills (
    id TEXT PRIMARY KEY,
    dag_name TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    record JSONB NOT NULL
);
CREATE INDEX backfills_by_dag ON backfills (dag_name, created_at DESC);
