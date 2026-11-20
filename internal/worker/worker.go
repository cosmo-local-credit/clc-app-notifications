package worker

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/cosmo-local-credit/clc-notifications/internal/store"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivertype"
	"github.com/robfig/cron/v3"
)

type jobWorker[T river.JobArgs] struct {
	river.WorkerDefaults[T]
	timeout time.Duration
	work    func(context.Context, *river.Job[T]) error
}

const (
	realtimeQueue    = "realtime"
	pushQueue        = "push"
	maintenanceQueue = "maintenance"
)

// New creates the notification worker without connecting to Postgres.
func New(o Opts) *Worker {
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	return &Worker{lo: o.Logger, pg: o.Store, realtime: o.Realtime, push: o.Push, directory: o.Directory}
}

// Bootstrap applies migrations and configures an insert-only or full River client.
func (w *Worker) Bootstrap(ctx context.Context, pool *pgxpool.Pool, o BootstrapOpts) error {
	if pool == nil || w.pg == nil {
		return fmt.Errorf("worker requires a pool and store")
	}
	if o.Migrations != "" {
		if err := store.Migrate(ctx, pool, o.Migrations); err != nil {
			return err
		}
	}
	if err := store.MigrateRiver(ctx, pool); err != nil {
		return err
	}
	cfg := &river.Config{Logger: w.lo}
	if o.Handlers {
		if w.realtime == nil || w.push == nil || w.directory == nil {
			return fmt.Errorf("worker handlers require realtime, push, and an approved-user directory")
		}
		cfg.Workers = river.NewWorkers()
		river.AddWorker(cfg.Workers, &jobWorker[FanoutInput]{timeout: 10 * time.Second, work: w.tryInApp})
		river.AddWorker(cfg.Workers, &jobWorker[dispatchArgs]{timeout: 10 * time.Second, work: w.dispatch})
		river.AddWorker(cfg.Workers, &pushWorker{service: w})
		river.AddWorker(cfg.Workers, &jobWorker[reconcileArgs]{timeout: 10 * time.Second, work: w.reconcile})
		river.AddWorker(cfg.Workers, &jobWorker[pruneSwapsArgs]{timeout: 30 * time.Second, work: w.pruneSwaps})
		cfg.Queues = map[string]river.QueueConfig{
			realtimeQueue:    {MaxWorkers: o.RealtimeWorkers},
			pushQueue:        {MaxWorkers: o.PushWorkers},
			maintenanceQueue: {MaxWorkers: 1},
		}
		cfg.JobTimeout = 30 * time.Second
		cfg.RescueStuckJobsAfter = o.RescueAfter
		cfg.CancelledJobRetentionPeriod = o.Retention
		cfg.CompletedJobRetentionPeriod = o.Retention
		cfg.DiscardedJobRetentionPeriod = o.Retention
		daily, err := cron.ParseStandard("CRON_TZ=UTC @daily")
		if err != nil {
			return err
		}
		cfg.PeriodicJobs = []*river.PeriodicJob{
			river.NewPeriodicJob(river.PeriodicInterval(time.Minute), func() (river.JobArgs, *river.InsertOpts) {
				return reconcileArgs{}, nil
			}, &river.PeriodicJobOpts{ID: (reconcileArgs{}).Kind(), RunOnStart: true}),
			river.NewPeriodicJob(daily, func() (river.JobArgs, *river.InsertOpts) {
				return pruneSwapsArgs{}, nil
			}, &river.PeriodicJobOpts{ID: (pruneSwapsArgs{}).Kind(), RunOnStart: true}),
		}
	}
	client, err := river.NewClient(riverpgxv5.New(pool), cfg)
	if err != nil {
		return err
	}
	w.client, w.pool, w.handlers = client, pool, o.Handlers
	return nil
}

// Start launches River's background worker loops.
func (w *Worker) Start(ctx context.Context) error {
	if w.client == nil || !w.handlers {
		return fmt.Errorf("worker handlers are not configured")
	}
	return w.client.Start(ctx)
}

// Shutdown drains workers before the database pool closes.
func (w *Worker) Shutdown(ctx context.Context) error {
	if w.client == nil || !w.handlers {
		return nil
	}
	return w.client.Stop(ctx)
}

// Submit inserts the initial job in the caller's transaction.
func (w *Worker) Submit(ctx context.Context, tx pgx.Tx, in FanoutInput) error {
	if w.client == nil {
		return fmt.Errorf("worker is not bootstrapped")
	}
	_, err := w.client.InsertTx(ctx, tx, in, nil)
	return err
}

func (w *jobWorker[T]) Timeout(*river.Job[T]) time.Duration { return w.timeout }

func (w *jobWorker[T]) Work(ctx context.Context, job *river.Job[T]) error {
	return w.work(ctx, job)
}

// completeJob commits the job and its application changes together.
func completeJob[T river.JobArgs](ctx context.Context, pool *pgxpool.Pool, job *river.Job[T], write func(pgx.Tx) error) error {
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if err := write(tx); err != nil {
			return err
		}
		completed, err := river.JobCompleteTx[*riverpgxv5.Driver](ctx, tx, job)
		if err != nil {
			return err
		}
		if completed.State != rivertype.JobStateCompleted || completed.Attempt != job.Attempt {
			return fmt.Errorf("job %d attempt %d no longer owns completion", job.ID, job.Attempt)
		}
		return nil
	})
}
