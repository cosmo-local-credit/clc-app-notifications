ALTER TABLE notifications ADD COLUMN handled_in_app_at timestamptz;
ALTER TABLE notification_receipts ADD COLUMN handled_in_app_at timestamptz;

---- create above / drop below ----

ALTER TABLE notification_receipts DROP COLUMN handled_in_app_at;
ALTER TABLE notifications DROP COLUMN handled_in_app_at;
