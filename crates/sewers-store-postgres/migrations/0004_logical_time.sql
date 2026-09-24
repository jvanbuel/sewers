-- The point in time a run is for (schedule tick, or creation for manual runs).
ALTER TABLE runs ADD COLUMN logical_time TIMESTAMPTZ;
UPDATE runs SET logical_time = created_at;
ALTER TABLE runs ALTER COLUMN logical_time SET NOT NULL;
