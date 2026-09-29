-- Secrets by name; `session` is what API processes sign sessions with.
CREATE TABLE secrets (
    name TEXT PRIMARY KEY,
    value BYTEA NOT NULL
);
