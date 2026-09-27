-- Which notifications have been sent (claimed by the process sending
-- them), so each is sent once however many schedulers follow the feed.
CREATE TABLE notification_claims (
    key        TEXT PRIMARY KEY,
    claimed_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX notification_claims_by_time ON notification_claims (claimed_at);
