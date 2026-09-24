-- query_runs: newest first, overall and per DAG.
CREATE INDEX runs_newest_idx ON runs (created_at DESC);
CREATE INDEX runs_dag_newest_idx ON runs (dag_name, created_at DESC);
DROP INDEX runs_created_at_idx;
