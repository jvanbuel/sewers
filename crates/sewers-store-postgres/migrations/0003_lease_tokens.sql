-- Fencing token: bumped whenever a different owner takes the lease, kept on
-- renewal and release, and checked by fenced writes.
ALTER TABLE runs ADD COLUMN lease_token BIGINT NOT NULL DEFAULT 0;
