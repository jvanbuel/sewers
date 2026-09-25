-- What tasks wrote: one row per (asset, partition) a successful attempt
-- produced, inserted in the same transaction as the task's success.
CREATE TABLE materializations (
    id            BIGSERIAL   PRIMARY KEY,
    asset         TEXT        NOT NULL,
    partition_key TEXT,
    dag_name      TEXT        NOT NULL,
    run_id        TEXT        NOT NULL,
    task_id       TEXT        NOT NULL,
    try_number    INT         NOT NULL,
    at            TIMESTAMPTZ NOT NULL
);
CREATE INDEX materializations_asset_idx ON materializations (asset, id);
CREATE INDEX materializations_partition_idx ON materializations (asset, partition_key, id);

-- Each asset is written by one DAG (the current definition of it).
CREATE TABLE asset_producers (
    asset    TEXT PRIMARY KEY,
    dag_name TEXT NOT NULL
);
CREATE INDEX asset_producers_dag_idx ON asset_producers (dag_name);
