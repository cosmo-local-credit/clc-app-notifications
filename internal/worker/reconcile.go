package worker

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
)

// reconcile persists terminal outcomes independently of River's job retention.
func (w *Worker) reconcile(ctx context.Context, job *river.Job[reconcileArgs]) error {
	return completeJob(ctx, w.pool, job, func(tx pgx.Tx) error {
		return w.pg.ReconcileDeliveries(ctx, tx)
	})
}
