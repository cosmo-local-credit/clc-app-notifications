# syntax=docker/dockerfile:1

FROM golang:1.26.3-bookworm AS build

ENV CGO_ENABLED=0

WORKDIR /src

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY go.mod go.sum ./
RUN go mod download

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
