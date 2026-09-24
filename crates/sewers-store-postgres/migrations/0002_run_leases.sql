-- Which scheduler is driving a run, and until when (by the server's clock).
ALTER TABLE runs
    ADD COLUMN lease_owner      TEXT,
    ADD COLUMN lease_expires_at TIMESTAMPTZ;
