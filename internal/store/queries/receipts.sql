-- name: upsert-receipt
-- $1 notification_id
-- $2 device_link_id
-- $3 received_at
-- $4 shown_at
-- $5 clicked_at
-- $6 client_received_at
-- $7 client_shown_at
-- $8 client_clicked_at
-- $9 handled_in_app_at
INSERT INTO notification_receipts (
    notification_id, device_link_id, received_at, shown_at, clicked_at,
    client_received_at, client_shown_at, client_clicked_at, handled_in_app_at
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
ON CONFLICT (notification_id, device_link_id) DO UPDATE SET
    received_at = COALESCE(notification_receipts.received_at, EXCLUDED.received_at),
    shown_at = COALESCE(notification_receipts.shown_at, EXCLUDED.shown_at),
    clicked_at = COALESCE(notification_receipts.clicked_at, EXCLUDED.clicked_at),
    client_received_at = COALESCE(notification_receipts.client_received_at, EXCLUDED.client_received_at),
    client_shown_at = COALESCE(notification_receipts.client_shown_at, EXCLUDED.client_shown_at),
    client_clicked_at = COALESCE(notification_receipts.client_clicked_at, EXCLUDED.client_clicked_at),
    handled_in_app_at = COALESCE(notification_receipts.handled_in_app_at, EXCLUDED.handled_in_app_at);
