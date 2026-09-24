-- DAGs known to the store: current definition and operator settings.
CREATE TABLE dags (
    name            TEXT PRIMARY KEY,
    dag_hash        TEXT        NOT NULL,
    paused          BOOLEAN     NOT NULL DEFAULT FALSE,
    max_active_runs INTEGER     NOT NULL,
    registered_by   TEXT        NOT NULL,
    registered_at   TIMESTAMPTZ NOT NULL,
    last_seen_at    TIMESTAMPTZ NOT NULL
);
