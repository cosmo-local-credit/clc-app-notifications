package worker

import (
	"time"

	"github.com/wafer-labs/cyclone"
)

// PruneSwaps deletes pool swap rows older than 7 days.
func (w *Worker) PruneSwaps(ctx cyclone.Context, _ struct{}) error {
	cutoff := time.Now().UTC().Add(-7 * 24 * time.Hour)
	return w.pg.DeleteSwapsBefore(ctx, ctx.CompletionTx(), cutoff)
}
