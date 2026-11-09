# clc-notifications

clc-notifications sends wallet notifications for Cosmo Local Credit (CLC).
It reads eth-tracker transfer events from NATS JetStream.
It keeps one notification for each recipient in Postgres.
It sends each notification in the app through Centrifugo and as Web Push.

A transfer from a pool does not notify the pool owner.
A swap payout does not notify the account that started the swap.
A swap that pays a different account notifies that account.
A pool transfer with no matching swap notifies after a short wait.

A replayed event does not make a second notification. You can run more than
one replica.

## Getting Started

One binary runs three roles. Set them in `service.roles`.

- `api`: device, acknowledgment, inbox sync, and realtime token routes.
- `bridge`: reads `TRACKER` events and stores notifications.
- `worker`: runs Cyclone jobs for realtime, Web Push, and reconciliation.

### Prerequisites

- Docker
- PostgreSQL. The tests use version 16.
- Read access to `public.users`, `public.vouchers`, and `public.pools` in the clc-core database
- NATS JetStream with the `TRACKER` stream from eth-tracker
- Centrifugo v6
- A GitHub token that can read `github.com/wafer-labs/cyclone`

See [docker-compose.yml](docker-compose.yml) for a single instance example.

### 1. Get the Docker image

CI publishes a `linux/amd64` image for each `v*` tag to
`ghcr.io/cosmo-local-credit/clc-app-notifications`, as the tag and as `latest`.
The workflow reads the
`CYCLONE_READ_TOKEN` secret to get the private Cyclone module.

To build locally, give the token as a BuildKit secret. The token does not go
into the image.

```bash
GITHUB_TOKEN="$(gh auth token)" docker buildx build \
  --secret id=github_token,env=GITHUB_TOKEN \
  --tag clc-notifications:latest .
```

### 2. Run the dependencies

`docker-compose.yml` starts Postgres, NATS, Centrifugo, and this service.
[`deploy/centrifugo.json`](deploy/centrifugo.json) configures Centrifugo.
`dev/docker-compose.yaml` starts only Postgres, on host port 5434.

eth-tracker makes the `TRACKER` stream. Start eth-tracker on the same NATS
server first. The bridge makes its own durable consumer.

The compose files hold development values. Do not use them in a shared
deployment.

Before upgrading an existing deployment, grant pool reads in the clc-core database:

```sql
GRANT SELECT ON public.pools TO clc_notifications_core;
```

Deploy this service before an app version that rejects `swap.completed`.
Startup migrations retire the old swap rows before the service processes jobs.

### 3. Set the config

[`config.toml`](config.toml) holds the non-secret settings. Each key has a
comment. Put the secrets in a `.env` file next to `config.toml`, or in
environment variables.

```bash
cp .env.example .env
```

A variable name is `NOTIFICATIONS_<SECTION>__<KEY>`. For example,
`NOTIFICATIONS_POSTGRES__DSN` sets `postgres.dsn`. Environment variables
override `.env`, and `.env` overrides `config.toml`.

Required secrets. Add the `NOTIFICATIONS_` prefix to each name.

| Variable                                | Roles       | Value |
| --------------------------------------- | ----------- | ----- |
| `POSTGRES__DSN`                         | all         | Notification database. Migrations run at startup. |
| `CORE__DSN`                             | all         | clc-core database, read only. |
| `NATS__URL`                             | bridge      | NATS server with the `TRACKER` stream. |
| `API__PUBLIC_KEY`                       | api         | clc-core Ed25519 public key, PEM (Privacy Enhanced Mail). Write each line break as `\n`. |
| `CURSOR__SECRET`                        | api         | 32 bytes minimum. Use the same value on all replicas. |
| `CENTRIFUGO__HMAC_SECRET`               | api         | Same as `client.token.hmac_secret_key` in Centrifugo. |
| `CENTRIFUGO__API_KEY`                   | worker      | Same as `http_api.key` in Centrifugo. |
| `PUSH__PUBLIC_KEY`, `PUSH__PRIVATE_KEY` | api, worker | VAPID (Voluntary Application Server Identification) key pair, base64url. |

To make a cursor secret and a VAPID key pair:

```bash
openssl rand -base64 32
npx web-push generate-vapid-keys
```

Settings to examine for each deployment:

| Key                        | Value |
| -------------------------- | ----- |
| `core.chain_id`            | Chain of the clc-core vouchers. Gnosis is 100. |
| `api.address`              | Listen address. The default is `:5005`. |
| `api.prod`                 | `true` in production. It requires `wss`. |
| `api.environment`          | Deployment name. |
| `api.cors`                 | Web app origins. |
| `api.trust_proxy`          | `true` behind a proxy that sets `X-Forwarded-For`. |
| `centrifugo.api_url`       | Centrifugo HTTP API, for the worker. |
| `centrifugo.websocket_url` | Public browser endpoint. |
| `push.subscriber`          | Contact URL for push services. |
| `postgres.max_conns`       | Minimum `cyclone.tx_slots` plus 6. |

### 4. Run the service

```bash
docker compose up
```

Or run the binary from the repository root. It reads `./migrations`.

```bash
make build
./build/clc-notifications -config config.toml
```

`GET /healthz` returns 200 when the API is up.

## API

Send `/api/notifications/*` through the clc-core API host. The `__clc_auth`
cookie is host-only. Browser requests need `credentials: "include"` and the
`X-Notification-Device-Token` header.

| Route                                | Use |
| ------------------------------------ | --- |
| `GET /vapid-public-key`              | VAPID public key and version. |
| `POST /devices/register`             | Register an installation. |
| `POST /devices/link-wallet`          | Link the installation to the user. |
| `POST /devices/unlink-wallet`        | Unlink the registration. |
| `POST /devices/disable`              | Stop delivery to the installation. |
| `POST /devices/refresh-subscription` | Replace the push subscription. |
| `POST /acks/delivery`                | Record receipt or display. Display cancels the push. |
| `POST /acks/click`                   | Record a click. |
| `POST /inbox/sync`                   | Get the next inbox page. |
| `POST /realtime/token`               | Get a Centrifugo token. |

Each response uses the envelope in [`pkg/api`](pkg/api/api.go).

### Kinds a device can parse

`devices/register`, `devices/refresh-subscription`, and `inbox/sync` take an
optional `kinds` array: the notification kinds the client build can parse.
The service stores the set for each installation.

- A request without `kinds` declares the v1 set, `voucher.received` and
  `offramp.completed`. That is every client released before messaging.
- `inbox/sync` returns only declared kinds. Web Push goes only to
  installations that declared the notification's kind.
- When a set gains a kind, the next sync from that installation returns
  `resetRequired: true` and the inbox from the start, so the kinds that were
  filtered out before arrive. A sync cursor issued before the change keeps
  getting the reset, so a lost response does not lose it.
- Each kind is lowercase and dot separated, at most 64 characters, and at most
  64 kinds per request.

### JSON structure

Centrifugo and Web Push messages use this body:

```js
{
    "notificationId": String,
    "kind": String,
    "title": String,
    "body": String,
    "createdAt": String,
    "targetUrl": String,
    "walletAddressTarget": String,
    "revision": Number,
    "voucherId": String,
    "registrationId": String,
    "deliveryExpiresAt": String,
}
```

`kind` is `voucher.received`. Only Web Push sets `registrationId` and
`deliveryExpiresAt`.

### Monitoring with NATS CLI

Install NATS CLI from
[here](https://github.com/nats-io/natscli?tab=readme-ov-file#installation).

```bash
nats consumer info TRACKER clc-notifications
```

Compare the pending count with the `TRACKER` retention.

- JetStream terminates a malformed event. No dead-letter queue keeps it.
- A temporary lookup or database error causes a retry.
- The bridge ignores an event that has no approved recipient.

## Development

```bash
gofmt -l .
go vet ./...
make lint
make test
```

Database tests read `NOTIFICATIONS_TEST_DSN` and skip when it is empty.
They reset the schema. Use a scratch database only.

```bash
docker compose -f dev/docker-compose.yaml up -d
docker compose -f dev/docker-compose.yaml exec postgres createdb -U postgres clc_notifications_test
NOTIFICATIONS_TEST_DSN="postgres://postgres:postgres@localhost:5434/clc_notifications_test?sslmode=disable" make test
```

The database tests share one schema. Do not call `t.Parallel` in them.

`make test-integration` runs the Cyclone workflow tests. It starts Postgres
with Docker when no test DSN is set.

`go test -race` needs `CGO_ENABLED=1` and a C compiler.
