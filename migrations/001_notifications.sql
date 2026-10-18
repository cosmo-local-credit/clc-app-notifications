CREATE TABLE notifications (
    id                  uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    event_id            text NOT NULL,
    user_id             text NOT NULL,
    kind                text NOT NULL,
    severity            text NOT NULL CHECK (severity IN ('low', 'medium')),
    title               text NOT NULL,
    body                text NOT NULL,
    data                jsonb NOT NULL DEFAULT '{}',
    run_id              text,
    displayed_at        timestamptz,
    read_at             timestamptz,
    delivery_expires_at timestamptz NOT NULL,
    created_at          timestamptz NOT NULL DEFAULT now(),
    UNIQUE (event_id, user_id)
);

CREATE INDEX notifications_by_user ON notifications (user_id, created_at DESC, id);

CREATE TABLE notification_tombstones (
    event_id   text NOT NULL,
    user_id    text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (event_id, user_id)
);

CREATE TABLE notification_devices (
    device_id       text PRIMARY KEY,
    capability_hash bytea NOT NULL CHECK (octet_length(capability_hash) = 32),
    push_enabled    boolean NOT NULL DEFAULT true,
    disabled_at     timestamptz,
    created_at      timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE notification_device_links (
    id             uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    device_id      text NOT NULL REFERENCES notification_devices (device_id),
    user_id        text NOT NULL,
    wallet_address text NOT NULL,
    generation     bigint NOT NULL CHECK (generation > 0),
    revoked_at     timestamptz,
    created_at     timestamptz NOT NULL DEFAULT now(),
    UNIQUE (device_id, generation)
);

CREATE UNIQUE INDEX notification_device_active_owner
    ON notification_device_links (device_id) WHERE revoked_at IS NULL;

CREATE TABLE notification_push_subscriptions (
    id            uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    device_id     text NOT NULL REFERENCES notification_devices (device_id),
    endpoint      text NOT NULL,
    keys          jsonb NOT NULL,
    vapid_version text NOT NULL,
    disabled_at   timestamptz,
    created_at    timestamptz NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX notification_active_push_endpoint
    ON notification_push_subscriptions (endpoint) WHERE disabled_at IS NULL;

CREATE TABLE notification_receipts (
    notification_id    uuid NOT NULL REFERENCES notifications (id),
    device_link_id     uuid NOT NULL REFERENCES notification_device_links (id),
    received_at        timestamptz,
    shown_at           timestamptz,
    clicked_at         timestamptz,
    client_received_at timestamptz,
    client_shown_at    timestamptz,
    client_clicked_at  timestamptz,
    PRIMARY KEY (notification_id, device_link_id)
);

CREATE TABLE notification_deliveries (
    id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    notification_id uuid NOT NULL REFERENCES notifications (id),
    channel         text NOT NULL CHECK (channel IN ('push')),
    target_id       text NOT NULL,
    device_link_id  uuid REFERENCES notification_device_links (id),
    run_id          text,
    status          text NOT NULL DEFAULT 'queued'
        CHECK (status IN ('queued', 'accepted', 'unreachable', 'suppressed', 'expired')),
    provider_ref    text,
    accepted_at     timestamptz,
    not_after       timestamptz NOT NULL,
    created_at      timestamptz NOT NULL DEFAULT now(),
    CHECK (channel <> 'push' OR device_link_id IS NOT NULL),
    UNIQUE (notification_id, channel, target_id)
);

CREATE INDEX notification_deliveries_by_notification
    ON notification_deliveries (notification_id, created_at);

CREATE TABLE notification_sync_heads (
    user_id  text PRIMARY KEY,
    revision bigint NOT NULL DEFAULT 0
);

CREATE TABLE notification_changes (
    user_id         text NOT NULL,
    revision        bigint NOT NULL,
    notification_id uuid NOT NULL,
    deleted         boolean NOT NULL DEFAULT false,
    PRIMARY KEY (user_id, revision)
);

---- create above / drop below ----

DROP TABLE IF EXISTS notification_changes;
DROP TABLE IF EXISTS notification_sync_heads;
DROP TABLE IF EXISTS notification_deliveries;
DROP TABLE IF EXISTS notification_receipts;
DROP TABLE IF EXISTS notification_push_subscriptions;
DROP TABLE IF EXISTS notification_device_links;
DROP TABLE IF EXISTS notification_devices;
DROP TABLE IF EXISTS notification_tombstones;
DROP TABLE IF EXISTS notifications;
