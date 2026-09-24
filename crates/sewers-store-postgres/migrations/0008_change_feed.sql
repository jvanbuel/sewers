-- The change feed: one row per change, written in the same transaction as
-- the change, as that transaction's last statement.
--
-- Readers follow it by `seq`, which is only safe if no transaction can
-- commit a smaller `seq` after a reader has seen a larger one. So inserts
-- take a transaction-scoped advisory lock first (held until commit): the
-- tail of writing transactions, from recording changes to commit, runs one
-- at a time, and `seq` order is commit order. Unlike reading below the
-- oldest running transaction id, this never stalls readers behind
-- unrelated long transactions.
CREATE TABLE changes (
    seq  BIGSERIAL PRIMARY KEY,
    at   TIMESTAMPTZ NOT NULL,
    kind JSONB       NOT NULL
);
CREATE INDEX changes_at_idx ON changes (at);

-- Runs before the rows (and their `seq` defaults) are formed.
CREATE FUNCTION sewers_serialize_changes() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_advisory_xact_lock(hashtext(TG_TABLE_SCHEMA || '.changes'));
    RETURN NULL;
END
$$;
CREATE TRIGGER changes_serialize BEFORE INSERT ON changes
    FOR EACH STATEMENT EXECUTE FUNCTION sewers_serialize_changes();

-- Wake listeners when a transaction that recorded changes commits
-- (NOTIFY is delivered on commit, once per transaction and payload).
CREATE FUNCTION sewers_notify_changes() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('sewers_changes', '');
    RETURN NULL;
END
$$;
CREATE TRIGGER changes_notify AFTER INSERT ON changes
    FOR EACH STATEMENT EXECUTE FUNCTION sewers_notify_changes();
