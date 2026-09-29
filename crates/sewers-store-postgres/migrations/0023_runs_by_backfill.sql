-- A backfill's runs (they carry its id in their trigger), newest first.
CREATE INDEX runs_by_backfill ON runs ((trigger->>'id'), created_at DESC)
    WHERE trigger->>'kind' = 'backfill';
