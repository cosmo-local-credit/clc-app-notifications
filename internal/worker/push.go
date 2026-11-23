package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/cosmo-local-credit/clc-notifications/internal/authn"
	"github.com/cosmo-local-credit/clc-notifications/internal/core"
	"github.com/cosmo-local-credit/clc-notifications/internal/push"
	"github.com/cosmo-local-credit/clc-notifications/internal/store"
	"github.com/cosmo-local-credit/clc-notifications/internal/wire"
	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
)

type (
	pushKeys struct {
		P256dh string `json:"p256dh"`
		Auth   string `json:"auth"`
	}

	pushWorker struct {
		river.WorkerDefaults[deliveryArgs]

		service *Worker
	}
)

func (*pushWorker) Timeout(*river.Job[deliveryArgs]) time.Duration { return 15 * time.Second }

func (*pushWorker) NextRetry(job *river.Job[deliveryArgs]) time.Time {
	delay := min(30*time.Second, time.Second<<min(job.Attempt, 5))
	retryAt := time.Now().Add(delay)
	if deadline := job.Args.NotAfter; !deadline.IsZero() && deadline.Before(retryAt) {
		return deadline
	}
	return retryAt
}

func (w *pushWorker) Work(ctx context.Context, job *river.Job[deliveryArgs]) error {
	return w.service.sendPush(ctx, job)
}

// sendPush delivers one subscription and records the outcome with River completion.
func (w *Worker) sendPush(ctx context.Context, job *river.Job[deliveryArgs]) error {
	delivery, err := w.pg.LoadPushSend(ctx, w.pool, job.Args.DeliveryID)
	if errors.Is(err, store.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if delivery.Status != "queued" {
		return nil
	}
	if status, stop := delivery.StopStatus(time.Now()); stop {
		return w.finishPush(ctx, job, delivery, status, "")
	}
	if err := w.stillApproved(ctx, delivery); err != nil {
		if core.IsPermanent(err) {
			return w.finishPush(ctx, job, delivery, "suppressed", "")
		}
		return err
	}
	// Recheck after the directory read so a foreground receipt received while
	// checking approval suppresses this attempt before the provider is called.
	delivery, err = w.pg.LoadPushSend(ctx, w.pool, job.Args.DeliveryID)
	if errors.Is(err, store.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if status, stop := delivery.StopStatus(time.Now()); stop {
		return w.finishPush(ctx, job, delivery, status, "")
	}
	deadline := delivery.NotAfter
	if delivery.DeliveryExpiresAt.Before(deadline) {
		deadline = delivery.DeliveryExpiresAt
	}
	ttl := push.RemainingTTL(time.Now(), deadline)
	if ttl <= 0 {
		return w.finishPush(ctx, job, delivery, "expired", "")
	}
	body, err := pushBody(delivery)
	if err != nil {
		w.lo.ErrorContext(ctx, "invalid push payload", "delivery_id", delivery.ID, "error", err)
		return w.finishPush(ctx, job, delivery, "failed", "")
	}
	keys, err := subscriptionKeys(delivery.Keys)
	if err != nil {
		w.lo.ErrorContext(ctx, "invalid push subscription keys", "delivery_id", delivery.ID)
		return w.finishPush(ctx, job, delivery, "failed", "")
	}
	sendCtx, cancel := context.WithDeadline(ctx, deadline)
	ref, err := w.push.Send(sendCtx, push.Request{
		Subscription: push.Subscription{
			Endpoint:     delivery.Endpoint,
			P256dh:       keys.P256dh,
			Auth:         keys.Auth,
			VAPIDVersion: delivery.VAPIDVersion,
		},
		Payload: body,
		TTL:     ttl,
		Urgency: "high",
		Topic:   push.TopicFor(delivery.NotificationID),
	})
	cancel()
	if err == nil {
		return w.finishPush(ctx, job, delivery, "accepted", ref)
	}
	if push.IsGone(err) {
		return w.finishPush(ctx, job, delivery, "unreachable", "")
	}
	if delay, ok := push.RetryAfter(err); ok {
		if remaining := time.Until(deadline); remaining > 0 {
			return river.JobSnooze(min(delay, remaining))
		}
		return w.finishPush(ctx, job, delivery, "expired", "")
	}
	if push.IsPermanent(err) {
		w.lo.WarnContext(ctx, "permanent push failure", "delivery_id", delivery.ID, "error", err)
		return w.finishPush(ctx, job, delivery, "failed", "")
	}
	return err
}

func (w *Worker) finishPush(ctx context.Context, job *river.Job[deliveryArgs], delivery store.PushSend, status, ref string) error {
	return completeJob(ctx, w.pool, job, func(tx pgx.Tx) error {
		switch status {
		case "accepted":
			return w.pg.RecordAccepted(ctx, tx, delivery.ID, ref)
		case "unreachable":
			if err := w.pg.DisableSubscription(ctx, tx, delivery.SubscriptionID); err != nil {
				return err
			}
		}
		return w.pg.RecordDeliveryStatus(ctx, tx, delivery.ID, status)
	})
}

func (w *Worker) stillApproved(ctx context.Context, delivery store.PushSend) error {
	if w.directory == nil {
		return fmt.Errorf("directory is not configured")
	}
	user, err := w.directory.ApprovedByID(ctx, delivery.UserID)
	if err != nil {
		return err
	}
	if delivery.Wallet != "" && !authn.SameAddress(delivery.Wallet, user.Address) {
		return core.ErrNotApproved
	}
	return nil
}

func pushBody(delivery store.PushSend) ([]byte, error) {
	base := wire.RealtimePayload(delivery.NotificationID, delivery.Kind, delivery.Title, delivery.Body, delivery.CreatedAt, wire.DecodeEventData(delivery.Data), 0)
	payload := wire.PushPayload(base, delivery.LinkID, delivery.DeliveryExpiresAt)
	payload.WalletAddressTarget = delivery.Wallet
	if payload.WalletAddressTarget == "" {
		payload.WalletAddressTarget = wire.DecodeEventData(delivery.Data).WalletAddressTarget
	}
	return json.Marshal(payload)
}

func subscriptionKeys(raw json.RawMessage) (pushKeys, error) {
	var keys pushKeys
	if err := json.Unmarshal(raw, &keys); err != nil {
		return keys, err
	}
	if keys.P256dh == "" || keys.Auth == "" {
		return keys, fmt.Errorf("push keys")
	}
	return keys, nil
}
