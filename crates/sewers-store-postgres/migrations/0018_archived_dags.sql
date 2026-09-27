-- Archived DAGs are kept (runs, versions) but not served.
ALTER TABLE dags ADD COLUMN archived BOOLEAN NOT NULL DEFAULT FALSE;
