package worker

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
)

// pruneSwaps deletes pool swap rows older than 7 days.
func (w *Worker) pruneSwaps(ctx context.Context, job *river.Job[pruneSwapsArgs]) error {
	cutoff := time.Now().UTC().Add(-7 * 24 * time.Hour)
	return completeJob(ctx, w.pool, job, func(tx pgx.Tx) error {
		return w.pg.DeleteSwapsBefore(ctx, tx, cutoff)
	})
}
