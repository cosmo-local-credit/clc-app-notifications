package worker

import (
	"errors"
	"fmt"
	"time"

	"github.com/cosmo-local-credit/clc-notifications/internal/core"
	"github.com/cosmo-local-credit/clc-notifications/internal/store"
	"github.com/wafer-labs/cyclone"
)

// Dispatch queues one independent push run per eligible subscription.
func (w *Worker) Dispatch(ctx cyclone.Context, in InAppResult, _ cyclone.AnyResult[DisplayAck]) (DispatchResult, error) {
	result := DispatchResult{NotificationID: in.NotificationID}
	note, err := w.pg.LoadNotification(ctx, w.pool, in.NotificationID)
	if errors.Is(err, store.ErrNotFound) {
		result.Reason = "retired"
		return result, nil
	}
	if err != nil {
		return result, err
	}
	if note.Displayed {
		result.Reason = "displayed"
		return result, nil
	}
	if !note.DeliveryExpiresAt.After(time.Now()) {
		result.Reason = "expired"
		return result, nil
	}
	if err := w.requireApproved(ctx, note.UserID); err != nil {
		if core.IsPermanent(err) {
			result.Reason = "not_approved"
			return result, nil
		}
		return result, err
	}
	subs, err := w.pg.EligibleSubscriptions(ctx, w.pool, note.UserID, note.Kind)
	if err != nil {
		return result, err
	}
	if len(subs) == 0 {
		result.Reason = "inbox_only"
		return result, nil
	}
	displayed, err := w.pg.LockNotificationState(ctx, ctx.CompletionTx(), note.ID)
	if errors.Is(err, store.ErrNotFound) {
		result.Reason = "retired"
		return result, nil
	}
	if err != nil {
		return result, err
	}
	if displayed || !note.DeliveryExpiresAt.After(time.Now()) {
		if displayed {
			result.Reason = "displayed"
		} else {
			result.Reason = "expired"
		}
		return result, nil
	}
	for _, sub := range subs {
		if err := w.queueDelivery(ctx, note, sub); err != nil {
			return result, err
		}
	}
	result.Reason = "fallback_scheduled"
	return result, nil
}

func (w *Worker) queueDelivery(ctx cyclone.Context, note store.Notification, sub store.PushTarget) error {
	remaining := time.Until(note.DeliveryExpiresAt)
	if remaining <= 0 {
		return nil
	}
	target := sub.LinkID + ":" + sub.SubscriptionID
	id, inserted, err := w.pg.InsertDelivery(ctx, ctx.CompletionTx(), note.ID, target, sub.LinkID, note.DeliveryExpiresAt)
	if err != nil || !inserted {
		return err
	}
	runID, err := cyclone.SubmitCompletion(ctx, w.client, w.delivery, DeliveryInput{DeliveryID: id},
		cyclone.WithRunDeadline(remaining))
	if err != nil {
		return err
	}
	return w.pg.SetDeliveryRun(ctx, ctx.CompletionTx(), id, string(runID))
}

func (w *Worker) requireApproved(ctx cyclone.Context, userID string) error {
	if w.directory == nil {
		return fmt.Errorf("directory is not configured")
	}
	_, err := w.directory.ApprovedByID(ctx, userID)
	return err
}
