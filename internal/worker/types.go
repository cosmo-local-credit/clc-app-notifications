package worker

import (
	"context"
	"log/slog"
	"time"

	"github.com/cosmo-local-credit/clc-notifications/internal/core"
	"github.com/cosmo-local-credit/clc-notifications/internal/push"
	"github.com/cosmo-local-credit/clc-notifications/internal/store"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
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

	// FanoutInput starts an in-app attempt. AckWait starts after the attempt.
	FanoutInput struct {
		NotificationID string        `json:"notification_id"`
		AckWait        time.Duration `json:"ack_wait"`
	}

	dispatchArgs struct {
		NotificationID string `json:"notification_id"`
	}

	deliveryArgs struct {
		DeliveryID string    `json:"delivery_id"`
		NotAfter   time.Time `json:"not_after"`
	}

	reconcileArgs  struct{}
	pruneSwapsArgs struct{}

	// Opts are the worker dependencies. New does not connect or migrate.
	Opts struct {
		Logger    *slog.Logger
		Store     *store.Store
		Realtime  Realtime
		Push      Pusher
		Directory core.Directory
	}

	// BootstrapOpts sizes River and applies migrations. Handlers is false for a producer.
	BootstrapOpts struct {
		Migrations      string
		Handlers        bool
		RealtimeWorkers int
		PushWorkers     int
		RescueAfter     time.Duration
		Retention       time.Duration
	}

	// Worker registers and submits notification jobs.
	Worker struct {
		lo        *slog.Logger
		pg        *store.Store
		pool      *pgxpool.Pool
		realtime  Realtime
		push      Pusher
		directory core.Directory
		client    *river.Client[pgx.Tx]
		handlers  bool
	}
)

func (FanoutInput) Kind() string    { return "notification.in_app" }
func (dispatchArgs) Kind() string   { return "notification.dispatch" }
func (deliveryArgs) Kind() string   { return "notification.push" }
func (reconcileArgs) Kind() string  { return "notification.reconcile" }
func (pruneSwapsArgs) Kind() string { return "notification.prune_swaps" }

func (FanoutInput) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: realtimeQueue, MaxAttempts: 3}
}

func (dispatchArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: realtimeQueue, MaxAttempts: 5}
}

func (deliveryArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: pushQueue, MaxAttempts: 10}
}

func (reconcileArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: maintenanceQueue, MaxAttempts: 5}
}

func (pruneSwapsArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: maintenanceQueue, MaxAttempts: 5}
}
