-- A run's params (name -> value), defaults filled in at creation.
ALTER TABLE runs ADD COLUMN params JSONB NOT NULL DEFAULT '{}';
