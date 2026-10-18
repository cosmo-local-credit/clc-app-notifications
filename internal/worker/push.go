package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/cosmo-local-credit/clc-notifications/internal/authn"
	"github.com/cosmo-local-credit/clc-notifications/internal/core"
	"github.com/cosmo-local-credit/clc-notifications/internal/push"
	"github.com/cosmo-local-credit/clc-notifications/internal/store"
	"github.com/cosmo-local-credit/clc-notifications/internal/wire"
	"github.com/wafer-labs/cyclone"
)

type (
	pushKeys struct {
		P256dh string `json:"p256dh"`
		Auth   string `json:"auth"`
	}
)

// SendPush delivers one subscription. Provider acceptance is recorded only from queued.
func (w *Worker) SendPush(ctx cyclone.Context, in DeliveryInput) error {
	delivery, err := w.pg.LoadPushSend(ctx, w.pool, in.DeliveryID)
	if err != nil {
		return err
	}
	now := time.Now()
	if status, stop := delivery.StopStatus(now); stop {
		return w.pg.RecordDeliveryStatus(ctx, ctx.CompletionTx(), delivery.ID, status)
	}
	if err := w.stillApproved(ctx, delivery); err != nil {
		if core.IsPermanent(err) {
			return w.pg.RecordDeliveryStatus(ctx, ctx.CompletionTx(), delivery.ID, "suppressed")
		}
		return err
	}
	ttl := push.RemainingTTL(now, delivery.NotAfter)
	if ttl <= 0 {
		return w.pg.RecordDeliveryStatus(ctx, ctx.CompletionTx(), delivery.ID, "expired")
	}
	body, err := pushBody(delivery)
	if err != nil {
		return cyclone.Permanent(err)
	}
	keys, err := subscriptionKeys(delivery.Keys)
	if err != nil {
		return cyclone.Permanent(err)
	}
	sendCtx, cancel := context.WithDeadline(ctx, delivery.NotAfter)
	defer cancel()
	ref, err := w.push.Send(sendCtx, push.Request{
		Subscription: push.Subscription{
			Endpoint:     delivery.Endpoint,
			P256dh:       keys.P256dh,
			Auth:         keys.Auth,
			VAPIDVersion: delivery.VAPIDVersion,
		},
		Payload: body,
		TTL:     ttl,
		Urgency: urgencyFor(delivery.Kind),
		Topic:   push.TopicFor(delivery.NotificationID),
	})
	if push.IsGone(err) {
		if err := w.pg.DisableSubscription(ctx, ctx.CompletionTx(), delivery.SubscriptionID); err != nil {
			return err
		}
		return w.pg.RecordDeliveryStatus(ctx, ctx.CompletionTx(), delivery.ID, "unreachable")
	}
	if err != nil {
		return classifyPush(err)
	}
	return w.pg.RecordAccepted(ctx, ctx.CompletionTx(), delivery.ID, ref)
}

func (w *Worker) stillApproved(ctx cyclone.Context, delivery store.PushSend) error {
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

func urgencyFor(kind string) string {
	if kind == "swap.completed" {
		return "normal"
	}
	return "high"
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
