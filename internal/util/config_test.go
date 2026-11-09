package util

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLoadConfigDotenvPrecedence(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.toml")
	if err := os.WriteFile(path, []byte("[cursor]\nsecret = 'from-toml'\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, ".env"), []byte("NOTIFICATIONS_CURSOR__SECRET=from-dotenv\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("NOTIFICATIONS_CURSOR__SECRET", "")
	if err := os.Unsetenv("NOTIFICATIONS_CURSOR__SECRET"); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadConfig(NewLogger(), path)
	if err != nil {
		t.Fatal(err)
	}
	if got := loaded.String("cursor.secret"); got != "from-dotenv" {
		t.Fatalf("dotenv value = %q", got)
	}
	if _, exists := os.LookupEnv("NOTIFICATIONS_CURSOR__SECRET"); exists {
		t.Fatal("loading dotenv changed the process environment")
	}
	t.Setenv("NOTIFICATIONS_CURSOR__SECRET", "from-process")
	loaded, err = LoadConfig(NewLogger(), path)
	if err != nil {
		t.Fatal(err)
	}
	if got := loaded.String("cursor.secret"); got != "from-process" {
		t.Fatalf("process override = %q", got)
	}
}

func TestLoadConfigRejectsInvalidDotenvWithoutDisclosingValues(t *testing.T) {
	dir := t.TempDir()
	secret := "private-environment-test-value"
	if err := os.WriteFile(filepath.Join(dir, ".env"), []byte("NOTIFICATIONS_CURSOR__SECRET='"+secret), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := LoadConfig(NewLogger(), filepath.Join(dir, "config.toml"))
	if err == nil || strings.Contains(err.Error(), secret) {
		t.Fatalf("dotenv parse error = %v", err)
	}
}

func TestParseConfigRequiresCoreForEveryRole(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.toml")
	body := `
[service]
roles = ["bridge"]
shutdown = "20s"

[postgres]
dsn = "postgres://example"
max_conns = 20

[core]
chain_id = 42220
max_conns = 4
status_cache = "30s"

[nats]
url = "nats://127.0.0.1:4222"
stream = "TRACKER"
consumer = "clc-notifications"

[api]
address = ":5005"
environment = "dev"
request_timeout = "15s"

[centrifugo]
api_url = "http://127.0.0.1:8000/api"
audience = "notifications"
token_ttl = "1h"

[push]
subscriber = "mailto:dev@example.com"
version = "v1"

[policy]
clock_skew = "2m"

[policy.voucher_received]
display_wait = "15s"
alert_lifetime = "1h"

[policy.messaging]
display_wait = "10s"
alert_lifetime = "1h"

[messaging]
enabled = false
stream = "MESSAGING"
consumer = "clc-notifications-messaging"
stale_after = "10m"

[bridge]
max_in_flight = 4
ack_wait = "30s"
handler_timeout = "20s"
resolve_nak = "5s"
db_nak = "2s"
swap_wait = "2s"
swap_wait_attempts = 5

[cyclone]
tx_slots = 8
realtime_workers = 2
push_workers = 2
max_reclaims = 5
retention = "168h"

[inbox]
page_size = 50
cursor_ttl = "720h"
feed_version = 1

[devices]
max_per_user = 10
enroll_per_minute = 20
`
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadConfig(NewLogger(), path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ParseConfig(loaded); err == nil {
		t.Fatal("missing core dsn")
	}
	t.Setenv("NOTIFICATIONS_CORE__DSN", "postgres://core")
	loaded, err = LoadConfig(NewLogger(), path)
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := ParseConfig(loaded)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Core.DSN != "postgres://core" || cfg.Policy.VoucherReceived.DisplayWait != 15*time.Second {
		t.Fatalf("cfg = %+v", cfg)
	}
	if cfg.Bridge.SwapWait != 2*time.Second || cfg.Bridge.SwapWaitAttempts != 5 {
		t.Fatalf("swap wait = %s %d", cfg.Bridge.SwapWait, cfg.Bridge.SwapWaitAttempts)
	}
	if cfg.Messaging.Enabled || cfg.Messaging.StaleAfter != 10*time.Minute || cfg.Policy.Messaging.DisplayWait != 10*time.Second {
		t.Fatalf("messaging = %+v %+v", cfg.Messaging, cfg.Policy.Messaging)
	}
	t.Setenv("NOTIFICATIONS_MESSAGING__ENABLED", "true")
	loaded, err = LoadConfig(NewLogger(), path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ParseConfig(loaded); err == nil || !strings.Contains(err.Error(), "centrifugo") {
		t.Fatalf("messaging without centrifugo api key = %v", err)
	}
	t.Setenv("NOTIFICATIONS_CENTRIFUGO__API_KEY", "key")
	loaded, err = LoadConfig(NewLogger(), path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg, err = ParseConfig(loaded); err != nil || !cfg.Messaging.Enabled || cfg.Messaging.Stream != "MESSAGING" {
		t.Fatalf("messaging enabled = %+v, %v", cfg.Messaging, err)
	}
	bad := strings.Replace(body, `swap_wait = "2s"`, `swap_wait = "0s"`, 1)
	if err := os.WriteFile(path, []byte(bad), 0o644); err != nil {
		t.Fatal(err)
	}
	loaded, err = LoadConfig(NewLogger(), path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ParseConfig(loaded); err == nil {
		t.Fatal("swap_wait")
	}
	if !OriginAllowed("http://app.localhost:3000", []string{"http://*.localhost:3000"}) {
		t.Fatal("wildcard origin")
	}
	if OriginAllowed("http://a.b.localhost:3000", []string{"http://*.localhost:3000"}) {
		t.Fatal("multi-label wildcard")
	}
}
