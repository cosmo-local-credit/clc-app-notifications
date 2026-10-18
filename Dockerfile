# syntax=docker/dockerfile:1

FROM golang:1.26.3-bookworm AS build

ENV CGO_ENABLED=0
ENV GOPRIVATE=github.com/wafer-labs/*

WORKDIR /src

RUN apt-get update \
    && apt-get install -y --no-install-recommends git ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY go.mod go.sum ./
# The token is a BuildKit secret. It is not written into an image layer.
RUN --mount=type=secret,id=github_token \
    sh -eu -c 'export GIT_CONFIG_COUNT=1; \
      export GIT_CONFIG_KEY_0="url.https://x-access-token:$(cat /run/secrets/github_token)@github.com/.insteadOf"; \
      export GIT_CONFIG_VALUE_0="https://github.com/"; \
      go mod download'

COPY . .
RUN go build -o /out/clc-notifications ./cmd/notifications

FROM debian:bookworm-slim

ENV DEBIAN_FRONTEND=noninteractive

WORKDIR /service

COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /out/clc-notifications .
COPY --from=build /src/migrations ./migrations
COPY --from=build /src/config.toml ./config.toml

EXPOSE 5005

CMD ["./clc-notifications", "-config", "config.toml"]
