-- name: lock-installation
-- $1 device_id
SELECT pg_advisory_xact_lock(hashtextextended($1, 0));

-- name: lock-user
-- $1 user_id
SELECT pg_advisory_xact_lock(hashtextextended('user:' || $1, 0));

-- name: select-device
-- $1 device_id
SELECT capability_hash, push_enabled, disabled_at
FROM notification_devices
WHERE device_id = $1
FOR UPDATE;

-- name: insert-device
-- $1 device_id
-- $2 capability_hash
INSERT INTO notification_devices (device_id, capability_hash)
VALUES ($1, $2);

-- name: clear-device-disabled
-- $1 device_id
UPDATE notification_devices SET disabled_at = NULL WHERE device_id = $1;

-- name: disable-device
-- $1 device_id
UPDATE notification_devices
SET disabled_at = COALESCE(disabled_at, now())
WHERE device_id = $1;

-- name: select-active-link
-- $1 device_id
SELECT id::text, user_id, wallet_address, generation
FROM notification_device_links
WHERE device_id = $1 AND revoked_at IS NULL
FOR UPDATE;

-- name: select-link
-- $1 id
SELECT id::text, device_id, user_id, wallet_address, generation, revoked_at IS NOT NULL
FROM notification_device_links
WHERE id = $1
FOR UPDATE;

-- name: insert-link
-- $1 device_id
-- $2 user_id
-- $3 wallet_address
-- $4 generation
INSERT INTO notification_device_links (device_id, user_id, wallet_address, generation)
VALUES ($1, $2, $3, $4)
RETURNING id::text, generation;

-- name: revoke-link
-- $1 id
UPDATE notification_device_links
SET revoked_at = now()
WHERE id = $1 AND revoked_at IS NULL;

-- name: max-generation
-- $1 device_id
SELECT COALESCE(MAX(generation), 0)
FROM notification_device_links
WHERE device_id = $1;

-- name: count-user-links
-- $1 user_id
SELECT count(*)
FROM notification_device_links
WHERE user_id = $1 AND revoked_at IS NULL;

-- name: insert-subscription
-- $1 device_id
-- $2 endpoint
-- $3 keys
-- $4 vapid_version
INSERT INTO notification_push_subscriptions (device_id, endpoint, keys, vapid_version)
VALUES ($1, $2, $3::jsonb, $4)
RETURNING id::text;

-- name: disable-device-subscriptions
-- $1 device_id
UPDATE notification_push_subscriptions
SET disabled_at = now()
WHERE device_id = $1 AND disabled_at IS NULL;

-- name: disable-subscription
-- $1 id
UPDATE notification_push_subscriptions
SET disabled_at = now()
WHERE id = $1 AND disabled_at IS NULL;

-- name: active-endpoint-owner
-- $1 endpoint
SELECT device_id
FROM notification_push_subscriptions
WHERE endpoint = $1 AND disabled_at IS NULL;

-- name: active-device-subscription
-- $1 device_id
SELECT id::text, endpoint, keys, vapid_version
FROM notification_push_subscriptions
WHERE device_id = $1 AND disabled_at IS NULL;

-- name: select-device-kinds
-- $1 device_id
SELECT kinds, kinds_epoch
FROM notification_devices
WHERE device_id = $1
FOR UPDATE;

-- name: update-device-kinds
-- $1 device_id
-- $2 kinds
-- $3 kinds_epoch
UPDATE notification_devices
SET kinds = $2::text[], kinds_epoch = $3
WHERE device_id = $1;
