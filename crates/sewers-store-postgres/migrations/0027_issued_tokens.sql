-- Every token signed for an attempt (see sewers_core::identity::IssuedToken),
-- gone with its run.
CREATE TABLE issued_tokens (
    run_id      TEXT        NOT NULL REFERENCES runs (run_id) ON DELETE CASCADE,
    jti         TEXT        NOT NULL,
    task_id     TEXT        NOT NULL,
    try_number  INTEGER     NOT NULL,
    attempt     TEXT        NOT NULL,
    subject     TEXT        NOT NULL,
    audience    TEXT        NOT NULL,
    kid         TEXT        NOT NULL,
    issued_at   TIMESTAMPTZ NOT NULL,
    expires_at  TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (run_id, jti)
);
