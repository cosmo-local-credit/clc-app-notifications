//go:build integration

package worker

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/cosmo-local-credit/clc-notifications/internal/core"
	"github.com/cosmo-local-credit/clc-notifications/internal/store"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

type (
	receiptDirectory struct {
		approvedDirectory

		record func(context.Context) error
	}
)

func TestHandledReceiptStopsQueuedAndRetryingPush(t *testing.T) {
	for _, retry := range []bool{false, true} {
		name := "queued"
		if retry {
			name = "retrying"
		}
		t.Run(name, func(t *testing.T) {
			sender := &countPush{err: errors.New("temporary provider failure")}
			f := deliveryEnvironment(t, sender)
			link := f.register(t, "phone", "auth")
			note := f.queueOnly(t)
			if retry {
				startWorker(t, f.worker)
				require.Eventually(t, func() bool { return sender.calls.Load() == 1 }, 10*time.Second, 10*time.Millisecond)
				require.Eventually(t, func() bool {
					var count int
					err := f.pool.QueryRow(t.Context(), "SELECT count(*) FROM river_job WHERE kind = 'notification.push' AND state IN ('available', 'retryable') AND cardinality(errors) > 0").Scan(&count)
					return err == nil && count == 1
				}, time.Second, 10*time.Millisecond)
			}
			f.handleInApp(t, note.ID, link)
			if !retry {
				startWorker(t, f.worker)
			}
			f.waitForDeliveries(t, note.ID, map[string]string{"phone": "suppressed"})
			var pushJob int64
			require.NoError(t, f.pool.QueryRow(t.Context(), "SELECT id FROM river_job WHERE kind = 'notification.push'").Scan(&pushJob))
			f.waitForState(t, pushJob, "completed")
			if retry {
				require.EqualValues(t, 1, sender.calls.Load())
			} else {
				require.Zero(t, sender.calls.Load())
			}
			stored, err := f.pg.LoadNotification(t.Context(), f.pool, note.ID)
			require.NoError(t, err)
			require.NotNil(t, stored.HandledInAppAt)
			require.Nil(t, stored.DisplayedAt)
			require.Nil(t, stored.ReadAt)
		})
	}
}

func TestHandledReceiptDuringApprovalCheckStopsProviderSend(t *testing.T) {
	sender := &countPush{}
	f := deliveryEnvironment(t, sender)
	link := f.register(t, "phone", "auth")
	note := f.queueOnly(t)
	f.worker.directory = receiptDirectory{record: func(ctx context.Context) error {
		return pgx.BeginFunc(ctx, f.pool, func(tx pgx.Tx) error {
			return f.pg.RecordReceipt(ctx, tx, store.ReceiptInput{
				NotificationID: note.ID, RegistrationID: link, DeviceID: "phone",
				TokenHash: make([]byte, 32), Received: true, HandledInApp: true,
			})
		})
	}}
	startWorker(t, f.worker)
	f.waitForDeliveries(t, note.ID, map[string]string{"phone": "suppressed"})
	require.Zero(t, sender.calls.Load())
}

func TestReconciliationRetainsHandledOutcome(t *testing.T) {
	f := deliveryEnvironment(t, &countPush{})
	link := f.register(t, "phone", "auth")
	note := f.queueOnly(t)
	f.handleInApp(t, note.ID, link)
	_, err := f.pool.Exec(t.Context(), "UPDATE river_job SET state = 'cancelled', finalized_at = now() WHERE kind = 'notification.push'")
	require.NoError(t, err)
	require.NoError(t, pgx.BeginFunc(t.Context(), f.pool, func(tx pgx.Tx) error {
		return f.pg.ReconcileDeliveries(t.Context(), tx)
	}))
	require.Equal(t, map[string]string{"phone": "suppressed"}, f.deliveryStatuses(t, note.ID))
	// Pruning River history must leave a terminal suppressed result, not a failed push.
	_, err = f.pool.Exec(t.Context(), "DELETE FROM river_job WHERE kind = 'notification.push'")
	require.NoError(t, err)
	page, err := f.pg.InboxPage(t.Context(), f.pool, store.InboxQuery{UserID: "42", Watermark: 1000, Limit: 50})
	require.NoError(t, err)
	require.Len(t, page.Messages, 1)
	require.Equal(t, "suppressed", page.Messages[0].PushStatus)
	require.NotEmpty(t, page.Messages[0].HandledInAppAt)
	require.Empty(t, page.Messages[0].ShownAt)
	require.Empty(t, page.Messages[0].ReadAt)
}

func (f deliveryFixture) queueOnly(t *testing.T) store.Notification {
	t.Helper()
	note := f.submit(t, time.Now().Add(time.Hour), time.Hour)
	// Exercise a durable push job independently from the initial realtime job.
	_, err := f.pool.Exec(t.Context(), "DELETE FROM river_job WHERE kind = 'notification.in_app'")
	require.NoError(t, err)
	subs, err := f.pg.EligibleSubscriptions(t.Context(), f.pool, note.UserID, note.Kind)
	require.NoError(t, err)
	require.Len(t, subs, 1)
	require.NoError(t, pgx.BeginFunc(t.Context(), f.pool, func(tx pgx.Tx) error {
		return f.worker.queueDelivery(t.Context(), tx, note, subs[0])
	}))
	return note
}

func (f deliveryFixture) handleInApp(t *testing.T, id, link string) {
	t.Helper()
	require.NoError(t, pgx.BeginFunc(t.Context(), f.pool, func(tx pgx.Tx) error {
		return f.pg.RecordReceipt(t.Context(), tx, store.ReceiptInput{
			NotificationID: id, RegistrationID: link, DeviceID: "phone",
			TokenHash: make([]byte, 32), Received: true, HandledInApp: true,
		})
	}))
}

func (d receiptDirectory) ApprovedByID(ctx context.Context, id string) (core.User, error) {
	if err := d.record(ctx); err != nil {
		return core.User{}, err
	}
	return d.approvedDirectory.ApprovedByID(ctx, id)
}

func TestPushRecheckHandlesDeletedDelivery(t *testing.T) {
	sender := &countPush{}
	f := deliveryEnvironment(t, sender)
	f.register(t, "phone", "auth")
	note := f.queueOnly(t)
	var pushJob int64
	require.NoError(t, f.pool.QueryRow(t.Context(), "SELECT id FROM river_job WHERE kind = 'notification.push'").Scan(&pushJob))
	f.worker.directory = receiptDirectory{record: func(ctx context.Context) error {
		_, err := f.pool.Exec(ctx, "DELETE FROM notification_deliveries WHERE notification_id = $1", note.ID)
		return err
	}}
	startWorker(t, f.worker)
	f.waitForState(t, pushJob, "completed")
	require.Zero(t, sender.calls.Load(), "a removed delivery must never reach the push provider")
}

func TestPushRecheckDatabaseFailureRetriesWithoutSending(t *testing.T) {
	sender := &countPush{}
	f := deliveryEnvironment(t, sender)
	f.register(t, "phone", "auth")
	f.queueOnly(t)
	var pushJob int64
	require.NoError(t, f.pool.QueryRow(t.Context(), "SELECT id FROM river_job WHERE kind = 'notification.push'").Scan(&pushJob))
	f.worker.directory = receiptDirectory{record: func(ctx context.Context) error {
		_, err := f.pool.Exec(ctx, "ALTER TABLE notification_deliveries RENAME TO unavailable_deliveries")
		return err
	}}
	startWorker(t, f.worker)
	require.Eventually(t, func() bool {
		var attempts int
		err := f.pool.QueryRow(t.Context(), "SELECT cardinality(errors) FROM river_job WHERE id = $1", pushJob).Scan(&attempts)
		return err == nil && attempts > 0
	}, 10*time.Second, 10*time.Millisecond)
	require.Zero(t, sender.calls.Load(), "a failed authoritative recheck must leave delivery retryable")
}
