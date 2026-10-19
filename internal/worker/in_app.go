package worker

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/cosmo-local-credit/clc-notifications/internal/core"
	"github.com/cosmo-local-credit/clc-notifications/internal/store"
	"github.com/cosmo-local-credit/clc-notifications/internal/wire"
	"github.com/wafer-labs/cyclone"
)

// TryInApp publishes when a subscriber may be present. Realtime errors do not fail the step.
func (w *Worker) TryInApp(ctx cyclone.Context, in FanoutInput) (InAppResult, error) {
	out := InAppResult{FanoutInput: in}
	if w.pool == nil || w.pg == nil {
		return out, context.Canceled
	}
	note, err := w.pg.LoadNotification(ctx, w.pool, in.NotificationID)
	if errors.Is(err, store.ErrNotFound) {
		out.Reason = "retired"
		w.signalAbsence(ctx)
		return out, nil
	}
	if err != nil {
		return out, err
	}
	if note.Displayed || !note.DeliveryExpiresAt.After(time.Now()) {
		out.Reason = "expired"
		if note.Displayed {
			out.Reason = "displayed"
		}
		w.signalAbsence(ctx)
		return out, nil
	}
	if err := w.requireApproved(ctx, note.UserID); err != nil {
		if core.IsPermanent(err) {
			out.Reason = "not_approved"
			w.signalAbsence(ctx)
			return out, nil
		}
		return out, err
	}
	revision, err := w.pg.LatestRevision(ctx, w.pool, note.UserID, note.ID)
	if err != nil {
		return out, err
	}
	payload := wire.RealtimePayload(note.ID, note.Kind, note.Title, note.Body, note.CreatedAt, wire.DecodeEventData(note.Data), revision)
	payload.DeliveryExpiresAt = note.DeliveryExpiresAt.UTC().Format(time.RFC3339)
	body, err := json.Marshal(payload)
	if err != nil {
		return out, err
	}
	presenceCtx, cancelPresence := context.WithTimeout(ctx, 500*time.Millisecond)
	count, presenceErr := w.realtime.Subscribers(presenceCtx, note.UserID)
	cancelPresence()
	if presenceErr == nil && count == 0 {
		out.Reason = "absent"
		w.signalAbsence(ctx)
		return out, nil
	}
	publishCtx, cancelPublish := context.WithTimeout(ctx, 2*time.Second)
	defer cancelPublish()
	if err := w.realtime.Publish(publishCtx, note.UserID, body); err != nil {
		out.Reason = "realtime_error"
		w.lo.Warn("realtime publish failed", "notification_id", in.NotificationID, "error", err)
		return out, nil
	}
	out.Published = true
	out.Reason = "published"
	return out, nil
}

func (w *Worker) signalAbsence(ctx cyclone.Context) {
	if err := SignalRun(ctx, w.client, ctx.RunID(), "absent"); err != nil {
		w.lo.Warn("absent signal failed", "run_id", ctx.RunID(), "error", err)
	}
}
