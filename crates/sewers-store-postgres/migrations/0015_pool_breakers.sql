-- Pools' circuit breakers: `breaker` holds the settings (NULL: none),
-- `breaker_state` the state and the failures counting towards tripping
-- it (NULL: closed, nothing counted yet). Both are JSON as sewers-core
-- (de)serialises them; the pool row's lock guards them.
ALTER TABLE pools ADD COLUMN breaker JSONB;
ALTER TABLE pools ADD COLUMN breaker_state JSONB;

-- How long a waiting task usually takes, for choosing a breaker's probe.
ALTER TABLE pool_waiters ADD COLUMN expected_secs BIGINT;
