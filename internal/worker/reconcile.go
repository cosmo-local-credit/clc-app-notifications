package worker

import (
	"github.com/wafer-labs/cyclone"
)

// Reconcile preserves terminal outcomes independently of best-effort Cyclone event hooks.
func (w *Worker) Reconcile(ctx cyclone.Context, _ struct{}) error {
	return w.pg.ReconcileDeliveries(ctx, ctx.CompletionTx())
}
