-- Pools: shared limits on running tasks. A task holds a slot (pool_slots)
-- from when it is granted one until it stops running; tasks waiting for one
-- stand in line (pool_waiters), by priority and then by `seq`.
CREATE TABLE pools (
    name        TEXT    PRIMARY KEY,
    slots       INTEGER NOT NULL CHECK (slots >= 0),
    description TEXT
);

CREATE TABLE pool_slots (
    run_id  TEXT NOT NULL,
    task_id TEXT NOT NULL,
    pool    TEXT NOT NULL,
    PRIMARY KEY (run_id, task_id)
);
CREATE INDEX pool_slots_by_pool ON pool_slots (pool);

CREATE TABLE pool_waiters (
    run_id   TEXT    NOT NULL,
    task_id  TEXT    NOT NULL,
    pool     TEXT    NOT NULL,
    priority INTEGER NOT NULL,
    seq      BIGSERIAL,
    PRIMARY KEY (run_id, task_id)
);
CREATE INDEX pool_waiters_line ON pool_waiters (pool, priority DESC, seq);
