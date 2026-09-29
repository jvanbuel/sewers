-- Sessions a person's identity provider ended: those `key` names started
-- at or before `at` are void, until `until` (when they have expired anyway).
CREATE TABLE session_revocations (
    key TEXT PRIMARY KEY,
    at TIMESTAMPTZ NOT NULL,
    until TIMESTAMPTZ NOT NULL
);
