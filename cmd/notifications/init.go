package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"sync"

	"github.com/cosmo-local-credit/clc-notifications/internal/api"
	"github.com/cosmo-local-credit/clc-notifications/internal/bridge"
	"github.com/cosmo-local-credit/clc-notifications/internal/centrifugo"
	"github.com/cosmo-local-credit/clc-notifications/internal/core"
	"github.com/cosmo-local-credit/clc-notifications/internal/messaging"
	"github.com/cosmo-local-credit/clc-notifications/internal/policy"
	"github.com/cosmo-local-credit/clc-notifications/internal/push"
	"github.com/cosmo-local-credit/clc-notifications/internal/store"
	"github.com/cosmo-local-credit/clc-notifications/internal/util"
	"github.com/cosmo-local-credit/clc-notifications/internal/worker"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	lo          *slog.Logger
	ko          util.Config
	pgPool      *pgxpool.Pool
	corePool    *pgxpool.Pool
	pg          *store.Store
	coreReader  *core.Reader
	directory   core.Directory
	workers     *worker.Worker
	httpHandler http.Handler
	bridgeRun   func(context.Context) error
)

func loadLogger() {
	if lo == nil {
		lo = util.NewLogger()
	}
}

func loadConfig(path string) {
	loaded, err := util.LoadConfig(lo, path)
	if err != nil {
		fatal("load config", err)
	}
	parsed, err := util.ParseConfig(loaded)
	if err != nil {
		fatal("parse config", err)
	}
	ko = parsed
}

func initPostgres() {
	if pgPool != nil {
		return
	}
	pool, err := newPool(ko.Postgres.DSN, ko.Postgres.MaxConns)
	if err != nil {
		fatal("postgres", err)
	}
	pgPool = pool
}

func initCore() {
	if corePool != nil {
		return
	}
	pool, err := newPool(ko.Core.DSN, ko.Core.MaxConns)
	if err != nil {
		fatal("core postgres", err)
	}
	corePool = pool
	coreReader = core.NewReader(corePool, ko.Core.ChainID, ko.Core.StatusCache)
	directory = coreReader
}

func initStore() {
	if pg != nil {
		return
	}
	queries, err := store.LoadQueries()
	if err != nil {
		fatal("load queries", err)
	}
	pg = store.New(queries)
}

func initWorker() {
	if workers != nil {
		return
	}
	keys := map[string]push.Key{}
	for version, item := range ko.Push.KeyRing() {
		keys[version] = push.Key{Version: item.Version, PublicKey: item.PublicKey, PrivateKey: item.PrivateKey}
	}
	var sender worker.Pusher
	var realtime worker.Realtime
	if ko.HasRole("worker") || ko.Push.Version != "" {
		sender = push.NewSender(ko.Push.Subscriber, keys, ko.Push.AllowInsecureEndpoints)
	}
	if ko.HasRole("worker") {
		realtime = centrifugo.New(ko.Centrifugo.APIURL, ko.Centrifugo.APIKey)
	}
	workers = worker.New(worker.Opts{
		Logger:    lo,
		Store:     pg,
		Realtime:  realtime,
		Push:      sender,
		Directory: directory,
	})
	err := workers.Bootstrap(context.Background(), pgPool, worker.BootstrapOpts{
		Migrations:      "migrations",
		Handlers:        ko.HasRole("worker"),
		TxSlots:         ko.Cyclone.TxSlots,
		RealtimeWorkers: ko.Cyclone.RealtimeWorkers,
		PushWorkers:     ko.Cyclone.PushWorkers,
		MaxReclaims:     ko.Cyclone.MaxReclaims,
		Retention:       ko.Cyclone.Retention,
	})
	if err != nil {
		fatal("cyclone", err)
	}
}

func initAPI() {
	if httpHandler != nil {
		return
	}
	server, err := api.New(lo, pgPool, pg, directory, workers.Client(), ko)
	if err != nil {
		fatal("api", err)
	}
	httpHandler = server.Handler()
}

func initBridge() {
	if bridgeRun != nil {
		return
	}
	rules := policy.New(ko.Policy)
	service := bridge.New(lo, pgPool, pg, directory, workers, rules, bridge.Config{
		URL:              ko.NATS.URL,
		Stream:           ko.NATS.Stream,
		Consumer:         ko.NATS.Consumer,
		ChainID:          ko.Core.ChainID,
		MaxInFlight:      ko.Bridge.MaxInFlight,
		AckWait:          ko.Bridge.AckWait,
		HandlerTimeout:   ko.Bridge.HandlerTimeout,
		ResolveNak:       ko.Bridge.ResolveNak,
		DBNak:            ko.Bridge.DBNak,
		SwapWait:         ko.Bridge.SwapWait,
		SwapWaitAttempts: ko.Bridge.SwapWaitAttempts,
	})
	if !ko.Messaging.Enabled {
		bridgeRun = service.Run
		return
	}
	intake := messaging.New(messaging.Opts{
		Logger:    lo,
		Pool:      pgPool,
		Store:     pg,
		Directory: coreReader,
		Worker:    workers,
		Realtime:  centrifugo.New(ko.Centrifugo.APIURL, ko.Centrifugo.APIKey),
		Rules:     rules,
	}, messaging.Config{
		URL:            ko.NATS.URL,
		Stream:         ko.Messaging.Stream,
		Consumer:       ko.Messaging.Consumer,
		MaxInFlight:    ko.Bridge.MaxInFlight,
		AckWait:        ko.Bridge.AckWait,
		HandlerTimeout: ko.Bridge.HandlerTimeout,
		ResolveNak:     ko.Bridge.ResolveNak,
		DBNak:          ko.Bridge.DBNak,
		StaleAfter:     ko.Messaging.StaleAfter,
	})
	bridgeRun = func(ctx context.Context) error {
		var wg sync.WaitGroup
		wg.Go(func() {
			if err := intake.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
				lo.Error("messaging intake stopped", "error", err)
			}
		})
		wg.Go(func() {
			if err := service.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
				lo.Error("bridge stopped", "error", err)
			}
		})
		wg.Wait()
		return nil
	}
}

func newPool(dsn string, maxConns int32) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	if maxConns > 0 {
		cfg.MaxConns = maxConns
	}
	if cfg.ConnConfig.RuntimeParams == nil {
		cfg.ConnConfig.RuntimeParams = map[string]string{}
	}
	// Cyclone rejects a pool whose default isolation is not read committed.
	cfg.ConnConfig.RuntimeParams["default_transaction_isolation"] = "read committed"
	return pgxpool.NewWithConfig(context.Background(), cfg)
}

func fatal(message string, err error) {
	lo.Error(message, "error", err)
	os.Exit(1)
}
