-- API users (only a hash of each token) and access policy rules (Casbin
-- `p` rules: subject, object, action; `g` rules: user, role, with v2 '').
CREATE TABLE users (
    name       TEXT        PRIMARY KEY,
    token_hash TEXT        NOT NULL UNIQUE,
    created_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE policy_rules (
    ptype TEXT NOT NULL,
    v0    TEXT NOT NULL,
    v1    TEXT NOT NULL,
    v2    TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (ptype, v0, v1, v2)
);
