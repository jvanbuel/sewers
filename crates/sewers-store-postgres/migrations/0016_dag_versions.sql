-- Every definition each DAG had: a row per registration that changed its
-- current definition (a rollback too), in `id` order.
CREATE TABLE dag_versions (
    id            BIGSERIAL PRIMARY KEY,
    dag_name      TEXT NOT NULL,
    dag_hash      TEXT NOT NULL REFERENCES dag_snapshots (hash),
    registered_at TIMESTAMPTZ NOT NULL,
    registered_by TEXT NOT NULL
);
CREATE INDEX dag_versions_by_dag ON dag_versions (dag_name, id);

-- DAGs registered before: their current definition is their first version.
INSERT INTO dag_versions (dag_name, dag_hash, registered_at, registered_by)
SELECT name, dag_hash, registered_at, registered_by FROM dags ORDER BY registered_at;
