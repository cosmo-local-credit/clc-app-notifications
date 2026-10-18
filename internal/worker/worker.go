package worker

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/cosmo-local-credit/clc-notifications/internal/store"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/wafer-labs/cyclone"
)

// New builds the fanout graph. It does not migrate or start workers.
func New(o Opts) *Worker {
	w := &Worker{
		lo:        o.Logger,
		pg:        o.Store,
		realtime:  o.Realtime,
		push:      o.Push,
		directory: o.Directory,
	}
	if w.lo == nil {
		w.lo = slog.Default()
	}
	w.tryInApp = cyclone.NewStep("notification.in_app", w.TryInApp,
		cyclone.WithQueue("realtime"), cyclone.WithMaxAttempts(3), cyclone.WithTimeout(10*time.Second))
	w.dispatch = cyclone.NewStep2("notification.dispatch", w.Dispatch,
		cyclone.WithQueue("realtime"), cyclone.WithMaxAttempts(5), cyclone.WithTimeout(10*time.Second))
	w.sendPush = cyclone.NewAction("notification.push", w.SendPush,
		cyclone.WithQueue("push"), cyclone.WithMaxAttempts(10), cyclone.WithTimeout(15*time.Second),
		cyclone.WithBackoff(func(attempt int) time.Duration {
			return min(30*time.Second, time.Second<<min(attempt, 5))
		}))
	w.reconcile = cyclone.NewAction("notification.reconcile", w.Reconcile,
		cyclone.WithQueue("maintenance"), cyclone.WithMaxAttempts(5), cyclone.WithTimeout(10*time.Second))
	w.pruneSwaps = cyclone.NewAction("notification.prune_swaps", w.PruneSwaps,
		cyclone.WithQueue("maintenance"), cyclone.WithMaxAttempts(5), cyclone.WithTimeout(30*time.Second))
	w.Fanout = cyclone.Define("notification.fanout", w.buildFanout)
	w.delivery = cyclone.Define("notification.delivery", func(b *cyclone.Builder, in DeliveryInput) error {
		w.sendPush.Do(b, cyclone.Lit(in), cyclone.ID("send"))
		return nil
	})
	return w
}

// Bootstrap migrates, constructs the Cyclone client, and validates the fanout.
func (w *Worker) Bootstrap(ctx context.Context, pool *pgxpool.Pool, o BootstrapOpts) error {
	if pool == nil || w.pg == nil || w.Fanout == nil {
		return fmt.Errorf("worker is incomplete")
	}
	w.pool = pool
	if o.Migrations != "" {
		if err := store.Migrate(ctx, pool, o.Migrations); err != nil {
			return err
		}
	}
	if err := cyclone.Migrate(ctx, pool); err != nil {
		return err
	}
	opts := []cyclone.ClientOption{cyclone.WithLogger(w.lo)}
	if o.Handlers {
		if w.realtime == nil || w.push == nil || w.directory == nil {
			return fmt.Errorf("worker handlers require realtime, push, and an approved-user directory")
		}
		if o.TxSlots < 1 || o.RealtimeWorkers < 1 || o.PushWorkers < 1 {
			return fmt.Errorf("worker counts must be positive")
		}
		opts = append(opts,
			cyclone.WithHandlers(w.tryInApp, w.dispatch, w.sendPush, w.reconcile, w.pruneSwaps),
			cyclone.WithWorkerQueues(map[string]int{
				"realtime":    o.RealtimeWorkers,
				"push":        o.PushWorkers,
				"maintenance": 1,
			}),
			cyclone.WithTxSlots(o.TxSlots),
			cyclone.WithMaxReclaims(o.MaxReclaims),
			cyclone.WithRetentionSweep(cyclone.RetentionConfig{DefaultAge: o.Retention}),
			cyclone.WithErrorHandler(func(ctx context.Context, event cyclone.StepEvent, err error) {
				w.lo.WarnContext(ctx, "notification step failed", "kind", event.Kind,
					"run_id", event.RunID, "state", event.State, "attempt", event.Attempt, "error", err)
			}),
		)
	}
	client, err := cyclone.New(pool, opts...)
	if err != nil {
		return err
	}
	w.client = client
	if err := w.Fanout.Validate(ctx, client, FanoutInput{
		NotificationID: "example", UserID: "example", Severity: "medium", AckWait: 15 * time.Second,
	}); err != nil {
		return err
	}
	if o.Handlers {
		if err := w.delivery.Validate(ctx, client, DeliveryInput{DeliveryID: "example"}); err != nil {
			return err
		}
		_, err := cyclone.ScheduleAction(ctx, client, "@every 1m", w.reconcile, struct{}{},
			cyclone.WithScheduleID("notification.reconcile"))
		if err != nil {
			return fmt.Errorf("schedule delivery reconciliation: %w", err)
		}
		_, err = cyclone.ScheduleAction(ctx, client, "@daily", w.pruneSwaps, struct{}{},
			cyclone.WithScheduleID("notification.prune_swaps"))
		if err != nil {
			return fmt.Errorf("schedule swap prune: %w", err)
		}
	}
	return nil
}

// Shutdown drains Cyclone before its database pool closes.
func (w *Worker) Shutdown(ctx context.Context) error {
	if w.client == nil {
		return nil
	}
	return w.client.Shutdown(ctx)
}

// Start runs the worker loops. A producer client returns ErrProducerOnly.
func (w *Worker) Start(ctx context.Context) error {
	if w.client == nil {
		return fmt.Errorf("worker is not bootstrapped")
	}
	return w.client.Start(ctx)
}

// Client returns the Cyclone client. API signals use it after Bootstrap.
func (w *Worker) Client() *cyclone.Client {
	return w.client
}

// Submit inserts the fanout run in the caller transaction.
func (w *Worker) Submit(ctx context.Context, tx pgx.Tx, in FanoutInput) (cyclone.RunID, error) {
	if w.client == nil || w.Fanout == nil {
		return "", fmt.Errorf("worker is not bootstrapped")
	}
	handle, err := w.Fanout.SubmitTx(ctx, w.client, tx, in)
	if err != nil {
		return "", err
	}
	return handle.ID(), nil
}

// PublishWakeups wakes workers after the caller commits. A publish failure stays logged.
func (w *Worker) PublishWakeups(ctx context.Context, wakeups *cyclone.Wakeups) {
	if w.client == nil {
		return
	}
	w.client.PublishWakeups(ctx, wakeups)
}

func (w *Worker) buildFanout(b *cyclone.Builder, in FanoutInput) error {
	attempted := w.tryInApp.Do(b, cyclone.Lit(in), cyclone.ID("in_app"))
	ack := cyclone.WaitAny[DisplayAck](b, []string{"displayed", "absent"},
		cyclone.After(attempted),
		cyclone.WithMaxWait(in.AckWait),
	)
	w.dispatch.Do(b, cyclone.Join2(attempted, ack), cyclone.ID("dispatch"))
	return nil
}
