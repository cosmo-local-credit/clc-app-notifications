-- name: insert-notification
-- $1 event_id
-- $2 user_id
-- $3 kind
-- $4 severity
-- $5 title
-- $6 body
-- $7 data
-- $8 delivery_expires_at
WITH ins AS (
    INSERT INTO notifications (
        event_id, user_id, kind, severity, title, body, data, delivery_expires_at
    )
    SELECT $1, $2, $3, $4, $5, $6, $7::jsonb, $8
    WHERE NOT EXISTS (
        SELECT 1 FROM notification_tombstones
        WHERE event_id = $1 AND user_id = $2
    )
    ON CONFLICT (event_id, user_id) DO NOTHING
    RETURNING id
)
SELECT id::text FROM ins;

-- name: lock-notification
-- $1 id
SELECT user_id, displayed_at IS NOT NULL, read_at IS NOT NULL, handled_in_app_at IS NOT NULL
FROM notifications
WHERE id = $1
FOR UPDATE;

-- name: mark-displayed
-- $1 id
UPDATE notifications
SET displayed_at = COALESCE(displayed_at, now())
WHERE id = $1;

-- name: mark-handled-in-app
-- $1 id
UPDATE notifications
SET handled_in_app_at = COALESCE(handled_in_app_at, now())
WHERE id = $1;

-- name: mark-read
-- $1 id
UPDATE notifications
SET read_at = COALESCE(read_at, now()),
    displayed_at = COALESCE(displayed_at, now())
WHERE id = $1;

-- name: load-notification-view
-- $1 id
SELECT id::text, user_id, kind, severity, title, body, data,
       displayed_at, read_at, handled_in_app_at, delivery_expires_at, created_at
FROM notifications
WHERE id = $1;
