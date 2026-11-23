-- name: bump-revision
-- $1 user_id
INSERT INTO notification_sync_heads (user_id, revision)
VALUES ($1, 1)
ON CONFLICT (user_id) DO UPDATE
SET revision = notification_sync_heads.revision + 1
RETURNING revision;

-- name: insert-change
-- $1 user_id
-- $2 revision
-- $3 notification_id
-- $4 deleted
INSERT INTO notification_changes (user_id, revision, notification_id, deleted)
VALUES ($1, $2, $3, $4);

-- name: sync-head
-- $1 user_id
SELECT revision FROM notification_sync_heads WHERE user_id = $1;

-- name: changes-after
-- $1 user_id
-- $2 after_revision
-- $3 watermark
-- $4 limit
SELECT revision, notification_id::text, deleted
FROM notification_changes
WHERE user_id = $1 AND revision > $2 AND revision <= $3
ORDER BY revision
LIMIT $4;

-- name: latest-change
-- $1 user_id
-- $2 notification_id
SELECT revision
FROM notification_changes
WHERE user_id = $1 AND notification_id = $2
ORDER BY revision DESC
LIMIT 1;

-- name: notifications-by-ids
-- $1 ids
SELECT id::text, user_id, kind, title, body, data, read_at, handled_in_app_at, created_at
FROM notifications
WHERE id::text = ANY($1::text[]);

-- name: receipts-for-link
-- $1 device_link_id
-- $2 notification ids
SELECT notification_id::text, received_at, shown_at, clicked_at
FROM notification_receipts
WHERE device_link_id = $1 AND notification_id::text = ANY($2::text[]);
