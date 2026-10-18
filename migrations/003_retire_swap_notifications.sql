-- Retire swap.completed rows as inbox deletions. The data cannot be restored.
WITH ranked AS (
    SELECT id, event_id, user_id,
           row_number() OVER (PARTITION BY user_id ORDER BY created_at, id) AS seq,
           count(*) OVER (PARTITION BY user_id) AS swap_count
    FROM notifications
    WHERE kind = 'swap.completed'
),
inserted_tombstones AS (
    INSERT INTO notification_tombstones (event_id, user_id)
    SELECT event_id, user_id FROM ranked
    ON CONFLICT DO NOTHING
),
heads AS (
    INSERT INTO notification_sync_heads (user_id, revision)
    SELECT user_id, max(swap_count)
    FROM ranked
    GROUP BY user_id
    ON CONFLICT (user_id) DO UPDATE
    SET revision = notification_sync_heads.revision + EXCLUDED.revision
    RETURNING user_id, revision
)
INSERT INTO notification_changes (user_id, revision, notification_id, deleted)
SELECT r.user_id, h.revision - r.swap_count + r.seq, r.id, true
FROM ranked r
JOIN heads h ON h.user_id = r.user_id;

DELETE FROM notification_receipts
WHERE notification_id IN (SELECT id FROM notifications WHERE kind = 'swap.completed');

DELETE FROM notification_deliveries
WHERE notification_id IN (SELECT id FROM notifications WHERE kind = 'swap.completed');

DELETE FROM notifications WHERE kind = 'swap.completed';

---- create above / drop below ----
