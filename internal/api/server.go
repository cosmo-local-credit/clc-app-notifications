package api

import (
	"context"
	"crypto/ed25519"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/cosmo-local-credit/clc-notifications/internal/authn"
	"github.com/cosmo-local-credit/clc-notifications/internal/core"
	"github.com/cosmo-local-credit/clc-notifications/internal/store"
	"github.com/cosmo-local-credit/clc-notifications/internal/util"
	"github.com/cosmo-local-credit/clc-notifications/pkg/api"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v5"
	"github.com/labstack/echo/v5/middleware"
	"github.com/wafer-labs/cyclone"
)

type (
	// API is the notification HTTP server.
	API struct {
		lo            *slog.Logger
		echo          *echo.Echo
		pool          *pgxpool.Pool
		pg            *store.Store
		directory     core.Directory
		client        *cyclone.Client
		publicKey     ed25519.PublicKey
		cfg           util.Config
		limit         *limiter
		vapidVersion  string
		vapidPublic   string
		allowInsecure bool
		keyVersions   map[string]struct{}
	}
)

// New builds the HTTP routes. The caller starts the handler.
func New(lo *slog.Logger, pool *pgxpool.Pool, pg *store.Store, directory core.Directory, client *cyclone.Client, cfg util.Config) (*API, error) {
	if lo == nil {
		lo = slog.Default()
	}
	key, err := authn.PublicKey(cfg.API.PublicKey)
	if err != nil {
		return nil, err
	}
	versions := map[string]struct{}{}
	for version := range cfg.Push.KeyRing() {
		if version != "" {
			versions[version] = struct{}{}
		}
	}
	a := &API{
		lo:            lo,
		pool:          pool,
		pg:            pg,
		directory:     directory,
		client:        client,
		publicKey:     key,
		cfg:           cfg,
		limit:         newLimiter(cfg.Devices.EnrollPerMinute),
		vapidVersion:  cfg.Push.Version,
		vapidPublic:   cfg.Push.PublicKey,
		allowInsecure: cfg.Push.AllowInsecureEndpoints,
		keyVersions:   versions,
	}
	e := echo.New()
	e.HTTPErrorHandler = a.onError
	bodyLimit := cfg.API.MaxBodyBytes
	if bodyLimit <= 0 {
		bodyLimit = 64 * 1024
	}
	timeout := cfg.API.RequestTimeout
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	e.Use(middleware.Recover())
	e.Use(middleware.BodyLimit(bodyLimit))
	e.Use(middleware.ContextTimeoutWithConfig(middleware.ContextTimeoutConfig{
		Timeout: timeout,
		ErrorHandler: func(_ *echo.Context, err error) error {
			if errors.Is(err, context.DeadlineExceeded) {
				return fail(http.StatusRequestTimeout, api.ErrCodeRequestTimeout, "request timeout")
			}
			return err
		},
	}))
	cors, err := middleware.CORSConfig{
		AllowCredentials: true,
		AllowMethods:     []string{http.MethodGet, http.MethodPost, http.MethodOptions},
		AllowHeaders:     []string{"Content-Type", authn.DeviceTokenHeader},
		UnsafeAllowOriginFunc: func(_ *echo.Context, origin string) (string, bool, error) {
			if util.OriginAllowed(origin, cfg.API.CORS) {
				return origin, true, nil
			}
			return "", false, nil
		},
	}.ToMiddleware()
	if err != nil {
		return nil, err
	}
	e.Use(cors)
	e.GET("/healthz", a.health)
	g := e.Group("/api/notifications")
	g.GET("/vapid-public-key", a.vapid)
	g.POST("/devices/register", a.register)
	g.POST("/devices/link-wallet", a.link)
	g.POST("/devices/unlink-wallet", a.unlink)
	g.POST("/devices/disable", a.disable)
	g.POST("/devices/refresh-subscription", a.refresh)
	g.POST("/acks/delivery", a.ackDelivery)
	g.POST("/acks/click", a.ackClick)
	g.POST("/inbox/sync", a.sync)
	g.POST("/realtime/token", a.realtimeToken)
	a.echo = e
	return a, nil
}

// Handler is the HTTP handler.
func (a *API) Handler() http.Handler {
	return a.echo
}

func (a *API) health(c *echo.Context) error {
	return a.write(c, http.StatusOK, map[string]any{"ok": true, "description": "operational"})
}

func (a *API) vapid(c *echo.Context) error {
	return a.write(c, http.StatusOK, map[string]string{
		"keyVersion": a.vapidVersion,
		"publicKey":  a.vapidPublic,
	})
}

func (a *API) withTx(ctx context.Context, fn func(pgx.Tx) error) error {
	tx, err := a.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
