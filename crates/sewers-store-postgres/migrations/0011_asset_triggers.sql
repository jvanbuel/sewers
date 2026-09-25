-- What an asset-triggered run consumed: [{asset, partition, materialization}].
ALTER TABLE runs ADD COLUMN inputs JSONB NOT NULL DEFAULT '[]';

-- Materializations reported by external systems have no run.
ALTER TABLE materializations
    ALTER COLUMN dag_name DROP NOT NULL,
    ALTER COLUMN run_id DROP NOT NULL,
    ALTER COLUMN task_id DROP NOT NULL,
    ALTER COLUMN try_number DROP NOT NULL,
    ADD COLUMN external_by TEXT;

-- The asset registry: DAG outputs (dag_name set) and external assets
-- (dag_name null), with their partitions.
ALTER TABLE asset_producers RENAME TO assets;
ALTER INDEX asset_producers_pkey RENAME TO assets_pkey;
ALTER INDEX asset_producers_dag_idx RENAME TO assets_dag_idx;
ALTER TABLE assets
    ALTER COLUMN dag_name DROP NOT NULL,
    ADD COLUMN partitions JSONB,
    ADD COLUMN description TEXT;
UPDATE assets AS a SET partitions = s.spec -> 'partitions'
FROM dags AS d JOIN dag_snapshots AS s ON s.hash = d.dag_hash
WHERE d.name = a.dag_name;
