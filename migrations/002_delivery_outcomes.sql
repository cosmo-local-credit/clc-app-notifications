ALTER TABLE notification_deliveries DROP CONSTRAINT notification_deliveries_status_check;
ALTER TABLE notification_deliveries ADD CONSTRAINT notification_deliveries_status_check
    CHECK (status IN ('queued', 'accepted', 'unreachable', 'suppressed', 'expired', 'failed', 'cancelled'));

CREATE INDEX notification_queued_deliveries
    ON notification_deliveries (created_at, id) WHERE status = 'queued';

---- create above / drop below ----

DROP INDEX notification_queued_deliveries;
UPDATE notification_deliveries SET status = 'unreachable' WHERE status IN ('failed', 'cancelled');
ALTER TABLE notification_deliveries DROP CONSTRAINT notification_deliveries_status_check;
ALTER TABLE notification_deliveries ADD CONSTRAINT notification_deliveries_status_check
    CHECK (status IN ('queued', 'accepted', 'unreachable', 'suppressed', 'expired'));
