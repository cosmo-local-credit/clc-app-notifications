package worker

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/cosmo-local-credit/clc-notifications/internal/core"
	"github.com/cosmo-local-credit/clc-notifications/internal/store"
	"github.com/cosmo-local-credit/clc-notifications/internal/wire"
	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
)

func (w *Worker) tryInApp(ctx context.Context, job *river.Job[FanoutInput]) error {
	note, err := w.pg.LoadNotification(ctx, w.pool, job.Args.NotificationID)
	if errors.Is(err, store.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if note.Displayed || note.HandledInAppAt != nil || !note.DeliveryExpiresAt.After(time.Now()) {
		return nil
	}
	if err := w.requireApproved(ctx, note.UserID); err != nil {
		if core.IsPermanent(err) {
			return nil
		}
		return err
	}
	revision, err := w.pg.LatestRevision(ctx, w.pool, note.UserID, note.ID)
	if err != nil {
		return err
	}
	payload := wire.RealtimePayload(note.ID, note.Kind, note.Title, note.Body, note.CreatedAt, wire.DecodeEventData(note.Data), revision)
	payload.DeliveryExpiresAt = note.DeliveryExpiresAt.UTC().Format(time.RFC3339)
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}

	var scheduledAt time.Time
	presenceCtx, cancelPresence := context.WithTimeout(ctx, 500*time.Millisecond)
	count, presenceErr := w.realtime.Subscribers(presenceCtx, note.UserID)
	cancelPresence()
	if presenceErr != nil || count > 0 {
		publishCtx, cancelPublish := context.WithTimeout(ctx, 2*time.Second)
		err := w.realtime.Publish(publishCtx, note.UserID, body)
		cancelPublish()
		if err != nil {
			w.lo.WarnContext(ctx, "realtime publish failed", "notification_id", note.ID, "error", err)
		}
		scheduledAt = time.Now().Add(job.Args.AckWait)
	}

	return completeJob(ctx, w.pool, job, func(tx pgx.Tx) error {
		_, err := w.client.InsertTx(ctx, tx, dispatchArgs{NotificationID: note.ID}, &river.InsertOpts{ScheduledAt: scheduledAt})
		return err
	})
}
