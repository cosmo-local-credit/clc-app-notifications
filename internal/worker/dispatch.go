package worker

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/cosmo-local-credit/clc-notifications/internal/core"
	"github.com/cosmo-local-credit/clc-notifications/internal/store"
	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
)

// dispatch queues one independent push job per eligible subscription.
func (w *Worker) dispatch(ctx context.Context, job *river.Job[dispatchArgs]) error {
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
	subs, err := w.pg.EligibleSubscriptions(ctx, w.pool, note.UserID, note.Kind)
	if err != nil || len(subs) == 0 {
		return err
	}

	return completeJob(ctx, w.pool, job, func(tx pgx.Tx) error {
		resolved, err := w.pg.LockNotificationState(ctx, tx, note.ID)
		if errors.Is(err, store.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if resolved || !note.DeliveryExpiresAt.After(time.Now()) {
			return nil
		}
		for _, sub := range subs {
			if err := w.queueDelivery(ctx, tx, note, sub); err != nil {
				return err
			}
		}
		return nil
	})
}

func (w *Worker) queueDelivery(ctx context.Context, tx pgx.Tx, note store.Notification, sub store.PushTarget) error {
	if !note.DeliveryExpiresAt.After(time.Now()) {
		return nil
	}
	target := sub.LinkID + ":" + sub.SubscriptionID
	id, inserted, err := w.pg.InsertDelivery(ctx, tx, note.ID, target, sub.LinkID, note.DeliveryExpiresAt)
	if err != nil || !inserted {
		return err
	}
	job, err := w.client.InsertTx(ctx, tx, deliveryArgs{DeliveryID: id, NotAfter: note.DeliveryExpiresAt}, nil)
	if err != nil {
		return err
	}
	return w.pg.SetDeliveryJob(ctx, tx, id, job.Job.ID)
}

func (w *Worker) requireApproved(ctx context.Context, userID string) error {
	if w.directory == nil {
		return fmt.Errorf("directory is not configured")
	}
	_, err := w.directory.ApprovedByID(ctx, userID)
	return err
}
