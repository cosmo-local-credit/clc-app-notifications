package util

import (
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/joho/godotenv"
	"github.com/knadh/koanf/parsers/toml"
	"github.com/knadh/koanf/providers/env"
	"github.com/knadh/koanf/providers/file"
	"github.com/knadh/koanf/v2"
)

const (
	// EnvPrefix is the environment prefix that overlays config.toml.
	EnvPrefix = "NOTIFICATIONS_"
)

type (
	// Config is the process configuration after env overlay and parsing.
	Config struct {
		Service    ServiceConfig
		Postgres   PostgresConfig
		Core       CoreConfig
		NATS       NATSConfig
		Messaging  MessagingConfig
		API        APIConfig
		Centrifugo CentrifugoConfig
		Push       PushConfig
		Policy     PolicyConfig
		Bridge     BridgeConfig
		River      RiverConfig
		Inbox      InboxConfig
		Devices    DevicesConfig
		Cursor     CursorConfig
	}

	// ServiceConfig selects which roles this process runs.
	ServiceConfig struct {
		Roles    []string
		Shutdown time.Duration
	}

	// PostgresConfig is the notification database pool.
	PostgresConfig struct {
		DSN      string
		MaxConns int32
	}

	// CoreConfig is the read-only clc-core database.
	CoreConfig struct {
		DSN         string
		ChainID     int
		MaxConns    int32
		StatusCache time.Duration
	}

	// NATSConfig is the tracker JetStream consumer.
	NATSConfig struct {
		URL      string
		Stream   string
		Consumer string
	}

	// MessagingConfig is the clc-core MESSAGING JetStream consumer. It runs in the bridge role.
	MessagingConfig struct {
		Enabled    bool
		Stream     string
		Consumer   string
		StaleAfter time.Duration
	}

	// APIConfig is the HTTP server.
	APIConfig struct {
		Address        string
		Prod           bool
		CORS           []string
		Environment    string
		PublicKey      string
		MaxBodyBytes   int64
		RequestTimeout time.Duration
		TrustProxy     bool
	}

	// CentrifugoConfig is the realtime HTTP API and connection token.
	CentrifugoConfig struct {
		APIURL       string
		WebsocketURL string
		APIKey       string
		HMACSecret   string
		Audience     string
		TokenTTL     time.Duration
	}

	// PushConfig is the VAPID key ring. ExtraKeys are previous versions.
	PushConfig struct {
		Subscriber             string
		Version                string
		PublicKey              string
		PrivateKey             string
		ExtraKeys              []PushKey
		AllowInsecureEndpoints bool
	}

	// PushKey is one VAPID version.
	PushKey struct {
		Version    string
		PublicKey  string
		PrivateKey string
	}

	// PolicyConfig holds per-kind display wait and alert lifetime.
	// Messaging applies to every messaging kind.
	PolicyConfig struct {
		ClockSkew       time.Duration
		VoucherReceived KindPolicy
		Messaging       KindPolicy
	}

	// KindPolicy is the timing for one notification kind.
	KindPolicy struct {
		DisplayWait   time.Duration
		AlertLifetime time.Duration
	}

	// BridgeConfig bounds tracker intake.
	BridgeConfig struct {
		MaxInFlight      int
		AckWait          time.Duration
		HandlerTimeout   time.Duration
		ResolveNak       time.Duration
		DBNak            time.Duration
		SwapWait         time.Duration
		SwapWaitAttempts int
	}

	// RiverConfig sizes the worker queues and configures job maintenance.
	RiverConfig struct {
		RealtimeWorkers int
		PushWorkers     int
		RescueAfter     time.Duration
		Retention       time.Duration
	}

	// InboxConfig sizes sync pages and cursor lifetime.
	InboxConfig struct {
		PageSize    int
		CursorTTL   time.Duration
		FeedVersion int
	}

	// DevicesConfig bounds enrollment.
	DevicesConfig struct {
		MaxPerUser      int
		EnrollPerMinute int
	}

	// CursorConfig is the inbox cursor MAC key.
	CursorConfig struct {
		Secret string
	}

	fileConfig struct {
		Service struct {
			Roles    []string `koanf:"roles"`
			Shutdown string   `koanf:"shutdown"`
		} `koanf:"service"`
		Postgres struct {
			DSN      string `koanf:"dsn"`
			MaxConns int32  `koanf:"max_conns"`
		} `koanf:"postgres"`
		Core struct {
			DSN         string `koanf:"dsn"`
			ChainID     int    `koanf:"chain_id"`
			MaxConns    int32  `koanf:"max_conns"`
			StatusCache string `koanf:"status_cache"`
		} `koanf:"core"`
		NATS struct {
			URL      string `koanf:"url"`
			Stream   string `koanf:"stream"`
			Consumer string `koanf:"consumer"`
		} `koanf:"nats"`
		Messaging struct {
			Enabled    bool   `koanf:"enabled"`
			Stream     string `koanf:"stream"`
			Consumer   string `koanf:"consumer"`
			StaleAfter string `koanf:"stale_after"`
		} `koanf:"messaging"`
		API struct {
			Address        string   `koanf:"address"`
			Prod           bool     `koanf:"prod"`
			CORS           []string `koanf:"cors"`
			Environment    string   `koanf:"environment"`
			PublicKey      string   `koanf:"public_key"`
			MaxBodyBytes   int64    `koanf:"max_body_bytes"`
			RequestTimeout string   `koanf:"request_timeout"`
			TrustProxy     bool     `koanf:"trust_proxy"`
		} `koanf:"api"`
		Centrifugo struct {
			APIURL       string `koanf:"api_url"`
			WebsocketURL string `koanf:"websocket_url"`
			APIKey       string `koanf:"api_key"`
			HMACSecret   string `koanf:"hmac_secret"`
			Audience     string `koanf:"audience"`
			TokenTTL     string `koanf:"token_ttl"`
		} `koanf:"centrifugo"`
		Push struct {
			Subscriber             string `koanf:"subscriber"`
			Version                string `koanf:"version"`
			PublicKey              string `koanf:"public_key"`
			PrivateKey             string `koanf:"private_key"`
			AllowInsecureEndpoints bool   `koanf:"allow_insecure_endpoints"`
			ExtraKeys              []struct {
				Version    string `koanf:"version"`
				PublicKey  string `koanf:"public_key"`
				PrivateKey string `koanf:"private_key"`
			} `koanf:"extra_keys"`
		} `koanf:"push"`
		Policy struct {
			ClockSkew       string `koanf:"clock_skew"`
			VoucherReceived struct {
				DisplayWait   string `koanf:"display_wait"`
				AlertLifetime string `koanf:"alert_lifetime"`
			} `koanf:"voucher_received"`
			Messaging struct {
				DisplayWait   string `koanf:"display_wait"`
				AlertLifetime string `koanf:"alert_lifetime"`
			} `koanf:"messaging"`
		} `koanf:"policy"`
		Bridge struct {
			MaxInFlight      int    `koanf:"max_in_flight"`
			AckWait          string `koanf:"ack_wait"`
			HandlerTimeout   string `koanf:"handler_timeout"`
			ResolveNak       string `koanf:"resolve_nak"`
			DBNak            string `koanf:"db_nak"`
			SwapWait         string `koanf:"swap_wait"`
			SwapWaitAttempts int    `koanf:"swap_wait_attempts"`
		} `koanf:"bridge"`
		River struct {
			RealtimeWorkers int    `koanf:"realtime_workers"`
			PushWorkers     int    `koanf:"push_workers"`
			RescueAfter     string `koanf:"rescue_after"`
			Retention       string `koanf:"retention"`
		} `koanf:"river"`
		Inbox struct {
			PageSize    int    `koanf:"page_size"`
			CursorTTL   string `koanf:"cursor_ttl"`
			FeedVersion int    `koanf:"feed_version"`
		} `koanf:"inbox"`
		Devices struct {
			MaxPerUser      int `koanf:"max_per_user"`
			EnrollPerMinute int `koanf:"enroll_per_minute"`
		} `koanf:"devices"`
		Cursor struct {
			Secret string `koanf:"secret"`
		} `koanf:"cursor"`
	}
)

// LoadConfig overlays TOML with its adjacent .env file and then the process environment.
func LoadConfig(lo *slog.Logger, path string) (*koanf.Koanf, error) {
	ko := koanf.New(".")
	if err := ko.Load(file.Provider(path), toml.Parser()); err != nil {
		if os.IsNotExist(err) {
			lo.Warn("config file not found; relying on environment", "path", path)
		} else {
			return nil, fmt.Errorf("parse config: %w", err)
		}
	}
	envPath := filepath.Join(filepath.Dir(path), ".env")
	values, err := godotenv.Read(envPath)
	if err != nil && !os.IsNotExist(err) {
		return nil, fmt.Errorf("cannot parse environment file %q", envPath)
	}
	for key, value := range values {
		if strings.HasPrefix(key, EnvPrefix) {
			mapped, parsed := envValue(key, value)
			if err := ko.Set(mapped, parsed); err != nil {
				return nil, fmt.Errorf("load environment key %q: %w", key, err)
			}
		}
	}
	err = ko.Load(env.ProviderWithValue(EnvPrefix, ".", envValue), nil)
	if err != nil {
		return nil, fmt.Errorf("load environment: %w", err)
	}
	return ko, nil
}

func envValue(key, value string) (string, any) {
	mapped := strings.ReplaceAll(strings.ToLower(strings.TrimPrefix(key, EnvPrefix)), "__", ".")
	value = strings.ReplaceAll(value, "\\n", "\n")
	if strings.Contains(value, "\n") {
		return mapped, value
	}
	if listKey(mapped) {
		return mapped, splitList(value)
	}
	return mapped, value
}

// ParseConfig converts the loaded map into Config and checks role constraints.
func ParseConfig(ko *koanf.Koanf) (Config, error) {
	var raw fileConfig
	if err := ko.Unmarshal("", &raw); err != nil {
		return Config{}, fmt.Errorf("unmarshal config: %w", err)
	}
	if !ko.Exists("river.realtime_workers") {
		raw.River.RealtimeWorkers = 8
	}
	if !ko.Exists("river.push_workers") {
		raw.River.PushWorkers = 8
	}
	if !ko.Exists("river.rescue_after") {
		raw.River.RescueAfter = "2m"
	}
	if !ko.Exists("river.retention") {
		raw.River.Retention = "168h"
	}
	cfg := Config{
		Service: ServiceConfig{Roles: raw.Service.Roles},
		Postgres: PostgresConfig{
			DSN:      raw.Postgres.DSN,
			MaxConns: raw.Postgres.MaxConns,
		},
		Core: CoreConfig{
			DSN:      raw.Core.DSN,
			ChainID:  raw.Core.ChainID,
			MaxConns: raw.Core.MaxConns,
		},
		NATS: NATSConfig{
			URL:      raw.NATS.URL,
			Stream:   raw.NATS.Stream,
			Consumer: raw.NATS.Consumer,
		},
		Messaging: MessagingConfig{
			Enabled:  raw.Messaging.Enabled,
			Stream:   raw.Messaging.Stream,
			Consumer: raw.Messaging.Consumer,
		},
		API: APIConfig{
			Address:      raw.API.Address,
			Prod:         raw.API.Prod,
			CORS:         raw.API.CORS,
			Environment:  raw.API.Environment,
			PublicKey:    raw.API.PublicKey,
			MaxBodyBytes: raw.API.MaxBodyBytes,
			TrustProxy:   raw.API.TrustProxy,
		},
		Centrifugo: CentrifugoConfig{
			APIURL:       raw.Centrifugo.APIURL,
			WebsocketURL: raw.Centrifugo.WebsocketURL,
			APIKey:       raw.Centrifugo.APIKey,
			HMACSecret:   raw.Centrifugo.HMACSecret,
			Audience:     raw.Centrifugo.Audience,
		},
		Push: PushConfig{
			Subscriber:             raw.Push.Subscriber,
			Version:                raw.Push.Version,
			PublicKey:              raw.Push.PublicKey,
			PrivateKey:             raw.Push.PrivateKey,
			AllowInsecureEndpoints: raw.Push.AllowInsecureEndpoints,
		},
		River: RiverConfig{
			RealtimeWorkers: raw.River.RealtimeWorkers,
			PushWorkers:     raw.River.PushWorkers,
		},
		Inbox: InboxConfig{
			PageSize:    raw.Inbox.PageSize,
			FeedVersion: raw.Inbox.FeedVersion,
		},
		Devices: DevicesConfig{
			MaxPerUser:      raw.Devices.MaxPerUser,
			EnrollPerMinute: raw.Devices.EnrollPerMinute,
		},
		Cursor: CursorConfig{Secret: raw.Cursor.Secret},
		Bridge: BridgeConfig{
			MaxInFlight:      raw.Bridge.MaxInFlight,
			SwapWaitAttempts: raw.Bridge.SwapWaitAttempts,
		},
	}
	var err error
	if cfg.Service.Shutdown, err = time.ParseDuration(raw.Service.Shutdown); err != nil {
		return Config{}, fmt.Errorf("service.shutdown: %w", err)
	}
	if cfg.Core.StatusCache, err = time.ParseDuration(raw.Core.StatusCache); err != nil {
		return Config{}, fmt.Errorf("core.status_cache: %w", err)
	}
	if cfg.API.RequestTimeout, err = time.ParseDuration(raw.API.RequestTimeout); err != nil {
		return Config{}, fmt.Errorf("api.request_timeout: %w", err)
	}
	if cfg.Centrifugo.TokenTTL, err = time.ParseDuration(raw.Centrifugo.TokenTTL); err != nil {
		return Config{}, fmt.Errorf("centrifugo.token_ttl: %w", err)
	}
	if cfg.Policy.ClockSkew, err = time.ParseDuration(raw.Policy.ClockSkew); err != nil {
		return Config{}, fmt.Errorf("policy.clock_skew: %w", err)
	}
	if cfg.Policy.VoucherReceived.DisplayWait, err = time.ParseDuration(raw.Policy.VoucherReceived.DisplayWait); err != nil {
		return Config{}, fmt.Errorf("policy.voucher_received.display_wait: %w", err)
	}
	if cfg.Policy.VoucherReceived.AlertLifetime, err = time.ParseDuration(raw.Policy.VoucherReceived.AlertLifetime); err != nil {
		return Config{}, fmt.Errorf("policy.voucher_received.alert_lifetime: %w", err)
	}
	if cfg.Policy.Messaging.DisplayWait, err = time.ParseDuration(raw.Policy.Messaging.DisplayWait); err != nil {
		return Config{}, fmt.Errorf("policy.messaging.display_wait: %w", err)
	}
	if cfg.Policy.Messaging.AlertLifetime, err = time.ParseDuration(raw.Policy.Messaging.AlertLifetime); err != nil {
		return Config{}, fmt.Errorf("policy.messaging.alert_lifetime: %w", err)
	}
	if cfg.Messaging.StaleAfter, err = time.ParseDuration(raw.Messaging.StaleAfter); err != nil {
		return Config{}, fmt.Errorf("messaging.stale_after: %w", err)
	}
	if cfg.Bridge.AckWait, err = time.ParseDuration(raw.Bridge.AckWait); err != nil {
		return Config{}, fmt.Errorf("bridge.ack_wait: %w", err)
	}
	if cfg.Bridge.HandlerTimeout, err = time.ParseDuration(raw.Bridge.HandlerTimeout); err != nil {
		return Config{}, fmt.Errorf("bridge.handler_timeout: %w", err)
	}
	if cfg.Bridge.ResolveNak, err = time.ParseDuration(raw.Bridge.ResolveNak); err != nil {
		return Config{}, fmt.Errorf("bridge.resolve_nak: %w", err)
	}
	if cfg.Bridge.DBNak, err = time.ParseDuration(raw.Bridge.DBNak); err != nil {
		return Config{}, fmt.Errorf("bridge.db_nak: %w", err)
	}
	if cfg.Bridge.SwapWait, err = time.ParseDuration(raw.Bridge.SwapWait); err != nil {
		return Config{}, fmt.Errorf("bridge.swap_wait: %w", err)
	}
	if cfg.River.RescueAfter, err = time.ParseDuration(raw.River.RescueAfter); err != nil {
		return Config{}, fmt.Errorf("river.rescue_after: %w", err)
	}
	if cfg.River.Retention, err = time.ParseDuration(raw.River.Retention); err != nil {
		return Config{}, fmt.Errorf("river.retention: %w", err)
	}
	if cfg.Inbox.CursorTTL, err = time.ParseDuration(raw.Inbox.CursorTTL); err != nil {
		return Config{}, fmt.Errorf("inbox.cursor_ttl: %w", err)
	}
	for _, extra := range raw.Push.ExtraKeys {
		cfg.Push.ExtraKeys = append(cfg.Push.ExtraKeys, PushKey{
			Version:    extra.Version,
			PublicKey:  extra.PublicKey,
			PrivateKey: extra.PrivateKey,
		})
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// Validate reports a configuration that cannot start safely.
func (c Config) Validate() error {
	if c.Service.Shutdown <= 0 {
		return fmt.Errorf("service.shutdown must be positive")
	}
	if len(c.Service.Roles) == 0 {
		return fmt.Errorf("service.roles is empty")
	}
	for _, role := range c.Service.Roles {
		switch role {
		case "api", "bridge", "worker":
		default:
			return fmt.Errorf("unknown role %q", role)
		}
	}
	if c.Postgres.DSN == "" {
		return fmt.Errorf("postgres.dsn is empty")
	}
	if c.Postgres.MaxConns < 1 {
		return fmt.Errorf("postgres.max_conns must be positive")
	}
	if c.HasRole("worker") {
		if c.River.RealtimeWorkers < 1 || c.River.PushWorkers < 1 {
			return fmt.Errorf("river worker counts must be positive")
		}
		if c.River.RescueAfter <= 30*time.Second || c.River.Retention <= 0 {
			return fmt.Errorf("river.rescue_after must exceed 30s and river.retention must be positive")
		}
	}
	if c.Policy.VoucherReceived.DisplayWait <= 0 {
		return fmt.Errorf("display wait must be positive")
	}
	if c.Policy.VoucherReceived.AlertLifetime <= 0 {
		return fmt.Errorf("alert lifetime must be positive")
	}
	if c.Policy.Messaging.DisplayWait <= 0 || c.Policy.Messaging.AlertLifetime <= 0 {
		return fmt.Errorf("policy.messaging timings must be positive")
	}
	if c.Messaging.StaleAfter <= 0 {
		return fmt.Errorf("messaging.stale_after must be positive")
	}
	if c.Bridge.SwapWait <= 0 {
		return fmt.Errorf("bridge.swap_wait must be positive")
	}
	if c.Bridge.SwapWaitAttempts < 1 {
		return fmt.Errorf("bridge.swap_wait_attempts must be positive")
	}
	if c.HasRole("api") {
		if c.API.PublicKey == "" {
			return fmt.Errorf("api.public_key is empty")
		}
		if c.API.Environment == "" {
			return fmt.Errorf("api.environment is empty")
		}
		if len(c.Cursor.Secret) < 32 {
			return fmt.Errorf("cursor.secret must be at least 32 bytes")
		}
		if c.Centrifugo.HMACSecret == "" || c.Centrifugo.Audience == "" {
			return fmt.Errorf("centrifugo token settings are incomplete")
		}
		endpoint, err := url.Parse(c.Centrifugo.WebsocketURL)
		if err != nil || endpoint.Host == "" || endpoint.User != nil ||
			(endpoint.Scheme != "ws" && endpoint.Scheme != "wss") || (c.API.Prod && endpoint.Scheme != "wss") {
			return fmt.Errorf("centrifugo.websocket_url must be a public WebSocket URL; production requires wss")
		}
		if c.Push.Version == "" || c.Push.PublicKey == "" || c.Push.PrivateKey == "" {
			return fmt.Errorf("push vapid key is incomplete")
		}
		if c.API.Prod && c.Push.AllowInsecureEndpoints {
			return fmt.Errorf("push.allow_insecure_endpoints is set in production")
		}
	}
	if (c.HasRole("api") || c.HasRole("bridge") || c.HasRole("worker")) && c.Core.DSN == "" {
		return fmt.Errorf("core.dsn is empty")
	}
	if c.HasRole("bridge") {
		if c.NATS.URL == "" || c.NATS.Stream == "" || c.NATS.Consumer == "" {
			return fmt.Errorf("nats consumer settings are incomplete")
		}
		if c.Bridge.MaxInFlight < 1 {
			return fmt.Errorf("bridge.max_in_flight must be positive")
		}
		if c.Messaging.Enabled {
			if c.Messaging.Stream == "" || c.Messaging.Consumer == "" {
				return fmt.Errorf("messaging consumer settings are incomplete")
			}
			if c.Messaging.Stream == c.NATS.Stream && c.Messaging.Consumer == c.NATS.Consumer {
				return fmt.Errorf("messaging.consumer must differ from nats.consumer")
			}
			// Sync publications go straight to Centrifugo from the bridge.
			if c.Centrifugo.APIURL == "" || c.Centrifugo.APIKey == "" {
				return fmt.Errorf("centrifugo api settings are incomplete")
			}
		}
	}
	if c.HasRole("api") && c.API.Address == "" {
		return fmt.Errorf("api.address is empty")
	}
	if c.Core.DSN != "" && c.Core.MaxConns < 1 {
		return fmt.Errorf("core.max_conns must be positive")
	}
	if c.HasRole("worker") && (c.Centrifugo.APIURL == "" || c.Centrifugo.APIKey == "") {
		return fmt.Errorf("centrifugo api settings are incomplete")
	}
	if c.Inbox.PageSize < 1 || c.Inbox.FeedVersion < 1 {
		return fmt.Errorf("inbox page settings are invalid")
	}
	if c.Devices.MaxPerUser < 1 {
		return fmt.Errorf("devices.max_per_user must be positive")
	}
	return nil
}

// HasRole reports whether this process runs role.
func (c Config) HasRole(role string) bool {
	return slices.Contains(c.Service.Roles, role)
}

// KeyRing returns the VAPID private keys by version, current version first.
func (c PushConfig) KeyRing() map[string]PushKey {
	ring := map[string]PushKey{
		c.Version: {Version: c.Version, PublicKey: c.PublicKey, PrivateKey: c.PrivateKey},
	}
	for _, extra := range c.ExtraKeys {
		if extra.Version != "" {
			ring[extra.Version] = extra
		}
	}
	return ring
}

func listKey(key string) bool {
	return strings.HasSuffix(key, ".cors") || strings.HasSuffix(key, ".roles")
}

func splitList(value string) []string {
	parts := strings.FieldsFunc(value, func(r rune) bool {
		return r == ',' || r == ' '
	})
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			out = append(out, part)
		}
	}
	return out
}
