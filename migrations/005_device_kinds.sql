-- The kinds each installation can parse. Existing rows are the v1 clients.
ALTER TABLE notification_devices
    ADD COLUMN kinds text[] NOT NULL DEFAULT ARRAY['voucher.received', 'offramp.completed'];
-- Advances when the declared set grows. A sync cursor from an older epoch is reset.
ALTER TABLE notification_devices
    ADD COLUMN kinds_epoch bigint NOT NULL DEFAULT 0;

---- create above / drop below ----

ALTER TABLE notification_devices DROP COLUMN kinds_epoch;
ALTER TABLE notification_devices DROP COLUMN kinds;
