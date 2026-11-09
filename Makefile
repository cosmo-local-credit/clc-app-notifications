BIN := clc-notifications

.PHONY: build lint test test-integration

build:
	CGO_ENABLED=0 go build -o build/$(BIN) ./cmd/notifications

lint:
	golangci-lint run ./...

# -p 1 because database tests share one scratch database. Do not call t.Parallel
# in those tests. NOTIFICATIONS_TEST_DSN skips them when it is empty.
test:
	NOTIFICATIONS_TEST_DSN="$(NOTIFICATIONS_TEST_DSN)" go test -p 1 ./...

test-integration:
	go test -tags integration -count=1 -p 1 -timeout 300s ./internal/worker ./internal/messaging
