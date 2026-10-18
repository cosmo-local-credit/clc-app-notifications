package worker

import (
	"context"
	"log/slog"
	"time"

	"github.com/cosmo-local-credit/clc-notifications/internal/core"
	"github.com/cosmo-local-credit/clc-notifications/internal/push"
	"github.com/cosmo-local-credit/clc-notifications/internal/store"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/wafer-labs/cyclone"
)

type (
	// Realtime is the Centrifugo presence and publish surface.
	Realtime interface {
		Subscribers(ctx context.Context, userID string) (int, error)
		Publish(ctx context.Context, userID string, payload []byte) error
	}

	// Pusher sends one Web Push. The caller bounds the context by the alert deadline.
	Pusher interface {
		Send(ctx context.Context, req push.Request) (string, error)
	}

	// FanoutInput is the notification workflow input. AckWait starts when in_app finishes.
	FanoutInput struct {
		NotificationID string
		UserID         string
		Severity       string
		AckWait        time.Duration
	}

	// InAppResult is the realtime attempt. Published is not a display receipt.
	InAppResult struct {
		FanoutInput

		Published bool
		Reason    string
	}

	// DisplayAck is the signal payload. The receipt itself is in Postgres.
	DisplayAck struct{}

	// DispatchResult records why push runs were or were not queued.
	DispatchResult struct {
		NotificationID string
		Reason         string
	}

	// DeliveryInput is one independent push run.
	DeliveryInput struct {
		DeliveryID string
	}

	// Opts are the worker dependencies. New does not connect or migrate.
	Opts struct {
		Logger    *slog.Logger
		Store     *store.Store
		Realtime  Realtime
		Push      Pusher
		Directory core.Directory
	}

	// BootstrapOpts sizes Cyclone and applies migrations. Handlers is false for a producer.
	BootstrapOpts struct {
		Migrations      string
		Handlers        bool
		TxSlots         int
		RealtimeWorkers int
		PushWorkers     int
		MaxReclaims     int
		Retention       time.Duration
	}

	// Worker registers the fanout handlers and submits runs.
	Worker struct {
		lo        *slog.Logger
		pg        *store.Store
		pool      *pgxpool.Pool
		realtime  Realtime
		push      Pusher
		directory core.Directory
		client    *cyclone.Client

		tryInApp   *cyclone.Step[FanoutInput, InAppResult]
		dispatch   *cyclone.Step[cyclone.Tuple2[InAppResult, cyclone.AnyResult[DisplayAck]], DispatchResult]
		sendPush   *cyclone.Action[DeliveryInput]
		reconcile  *cyclone.Action[struct{}]
		pruneSwaps *cyclone.Action[struct{}]
		delivery   *cyclone.Workflow[DeliveryInput]
		Fanout     *cyclone.Workflow[FanoutInput]
	}
)
