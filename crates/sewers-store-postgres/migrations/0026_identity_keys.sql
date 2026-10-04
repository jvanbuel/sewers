-- The keys tasks' tokens are signed with (see sewers_core::identity):
-- the newest signs, all are published.
CREATE TABLE identity_keys (
    kid TEXT PRIMARY KEY,
    created_at TIMESTAMPTZ NOT NULL,
    private_der BYTEA NOT NULL,
    public_jwk JSONB NOT NULL
);
