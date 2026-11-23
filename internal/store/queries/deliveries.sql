-- name: insert-delivery
-- $1 notification_id
-- $2 channel
-- $3 target_id
-- $4 device_link_id
-- $5 not_after
INSERT INTO notification_deliveries (
    notification_id, channel, target_id, device_link_id, not_after
)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (notification_id, channel, target_id) DO NOTHING
RETURNING id::text;

-- name: set-delivery-job
-- $1 id
-- $2 job_id
UPDATE notification_deliveries SET river_job_id = $2 WHERE id = $1;

-- name: load-push-delivery
-- $1 id
SELECT
    d.id::text,
    d.notification_id::text,
    d.status,
    d.not_after,
    d.device_link_id::text,
    d.target_id,
    n.user_id,
    n.kind,
    n.title,
    n.body,
    n.data,
    n.created_at,
    n.displayed_at,
    n.handled_in_app_at,
    n.delivery_expires_at,
    dev.device_id,
    dev.push_enabled,
    dev.disabled_at,
    l.user_id,
    l.wallet_address,
    l.generation,
    l.revoked_at,
    s.id::text,
    s.endpoint,
    s.keys,
    s.vapid_version,
    s.disabled_at,
    COALESCE(n.kind = ANY(dev.kinds), false)
FROM notification_deliveries d
JOIN notifications n ON n.id = d.notification_id
LEFT JOIN notification_device_links l ON l.id = d.device_link_id
LEFT JOIN notification_devices dev ON dev.device_id = l.device_id
LEFT JOIN notification_push_subscriptions s
    ON s.device_id = l.device_id
   AND s.disabled_at IS NULL
   AND (l.id::text || ':' || s.id::text) = d.target_id
WHERE d.id = $1;

-- name: record-delivery-status
-- $1 id
-- $2 status
WITH changed AS (
    UPDATE notification_deliveries
    SET status = $2
    WHERE id = $1 AND status = 'queued'
    RETURNING notification_id
)
SELECT n.user_id, n.id::text
FROM changed JOIN notifications n ON n.id = changed.notification_id;

-- name: record-delivery-accepted
-- $1 id
-- $2 provider_ref
WITH changed AS (
    UPDATE notification_deliveries
    SET status = 'accepted', provider_ref = NULLIF($2, ''), accepted_at = now()
    WHERE id = $1 AND status = 'queued'
    RETURNING notification_id
)
SELECT n.user_id, n.id::text
FROM changed JOIN notifications n ON n.id = changed.notification_id;

-- name: eligible-subscriptions
-- $1 user_id
-- $2 kind. Only installations that declared it are eligible.
SELECT s.id::text, l.id::text, s.endpoint, s.keys, s.vapid_version
FROM notification_push_subscriptions s
JOIN notification_devices d ON d.device_id = s.device_id
JOIN notification_device_links l ON l.device_id = d.device_id AND l.revoked_at IS NULL
WHERE l.user_id = $1
  AND d.disabled_at IS NULL
  AND d.push_enabled
  AND $2 = ANY(d.kinds)
  AND s.disabled_at IS NULL;

-- name: delivery-summary
-- $1 notification_id
SELECT
    CASE
        WHEN d.status <> 'queued' THEN d.status
        WHEN n.handled_in_app_at IS NOT NULL THEN 'suppressed'
        WHEN r.state = 'cancelled' THEN 'cancelled'
        WHEN r.state IN ('discarded', 'completed') OR (d.river_job_id IS NOT NULL AND r.id IS NULL)
            THEN CASE WHEN d.not_after <= now() THEN 'expired' ELSE 'failed' END
        ELSE d.status
    END,
    d.accepted_at
FROM notification_deliveries d
JOIN notifications n ON n.id = d.notification_id
LEFT JOIN LATERAL (
    SELECT id, state FROM river_job
    WHERE id = d.river_job_id AND d.status = 'queued'
) r ON true
WHERE d.notification_id = $1
ORDER BY d.created_at;

-- name: delivery-summaries
-- $1 notification ids
SELECT d.notification_id::text,
    CASE
        WHEN d.status <> 'queued' THEN d.status
        WHEN n.handled_in_app_at IS NOT NULL THEN 'suppressed'
        WHEN r.state = 'cancelled' THEN 'cancelled'
        WHEN r.state IN ('discarded', 'completed') OR (d.river_job_id IS NOT NULL AND r.id IS NULL)
            THEN CASE WHEN d.not_after <= now() THEN 'expired' ELSE 'failed' END
        ELSE d.status
    END,
    d.accepted_at
FROM notification_deliveries d
JOIN notifications n ON n.id = d.notification_id
LEFT JOIN LATERAL (
    SELECT id, state FROM river_job
    WHERE id = d.river_job_id AND d.status = 'queued'
) r ON true
WHERE d.notification_id::text = ANY($1::text[])
ORDER BY d.created_at;

-- name: reconcile-deliveries
WITH selected AS (
    SELECT d.id,
        CASE
            WHEN n.handled_in_app_at IS NOT NULL THEN 'suppressed'
            WHEN r.state = 'cancelled' THEN 'cancelled'
            WHEN d.not_after <= now() THEN 'expired'
            ELSE 'failed'
        END AS status
    FROM notification_deliveries d
    JOIN notifications n ON n.id = d.notification_id
    LEFT JOIN LATERAL (
        SELECT id, state FROM river_job WHERE id = d.river_job_id
    ) r ON true
    WHERE d.status = 'queued' AND d.river_job_id IS NOT NULL
      AND (r.state IN ('discarded', 'cancelled', 'completed') OR r.id IS NULL)
    ORDER BY d.created_at, d.id
    LIMIT 500
    FOR UPDATE OF d SKIP LOCKED
), changed AS (
    UPDATE notification_deliveries d SET status = selected.status
    FROM selected
    WHERE d.id = selected.id AND d.status = 'queued'
    RETURNING d.notification_id
)
SELECT DISTINCT n.user_id, n.id::text
FROM changed JOIN notifications n ON n.id = changed.notification_id
ORDER BY n.user_id, n.id::text;
