//go:build integration

package worker

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cosmo-local-credit/clc-notifications/internal/push"
	"github.com/cosmo-local-credit/clc-notifications/internal/store"
	"github.com/cosmo-local-credit/clc-notifications/internal/testdb"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type (
	countPush struct {
		calls atomic.Int32
		err   error
	}

	deliveryFixture struct {
		pool   *pgxpool.Pool
		worker *Worker
		pg     *store.Store
	}
)

func (p *countPush) Send(context.Context, push.Request) (string, error) {
	p.calls.Add(1)
	return "accepted-by-test-provider", p.err
}

func TestIndependentDeliveryFailureAndDurableOutcome(t *testing.T) {
	sender := &countPush{}
	f := deliveryEnvironment(t, sender)
	f.register(t, "good", "auth")
	f.register(t, "bad", "")
	note := f.submit(t, time.Now().Add(time.Hour), time.Second)
	startWorker(t, f.worker)

	want := map[string]string{"bad": "failed", "good": "accepted"}
	f.waitForDeliveries(t, note.ID, want)
	require.EqualValues(t, 1, sender.calls.Load())
	_, err := f.pool.Exec(t.Context(), "DELETE FROM river_job WHERE kind = 'notification.push' AND state = 'completed'")
	require.NoError(t, err)
	require.Equal(t, want, f.deliveryStatuses(t, note.ID))

	page, err := f.pg.InboxPage(t.Context(), f.pool, store.InboxQuery{
		UserID: "42", After: 0, Watermark: 1000, Limit: 50,
	})
	require.NoError(t, err)
	require.Len(t, page.Messages, 1)
	require.Equal(t, "sent", page.Messages[0].PushStatus)
}

func TestExpiredReplayRemainsInboxOnly(t *testing.T) {
	sender := &countPush{}
	published := &atomic.Int32{}
	f := deliveryEnvironment(t, sender)
	f.worker.realtime = countRealtime{count: 1, published: published}
	f.register(t, "phone", "auth")
	note := f.submit(t, time.Now().Add(-time.Hour), time.Second)
	jobID := f.waitForJob(t, FanoutInput{}.Kind(), note.ID)
	startWorker(t, f.worker)
	f.waitForState(t, jobID, "completed")
	require.Zero(t, published.Load())
	require.Zero(t, sender.calls.Load())
	require.Empty(t, f.deliveryStatuses(t, note.ID))
	stored, err := f.pg.LoadNotification(t.Context(), f.pool, note.ID)
	require.NoError(t, err)
	require.Equal(t, note.ID, stored.ID)
}

func TestDeliverySubmissionRollsBackWithCompletion(t *testing.T) {
	f := deliveryEnvironment(t, &countPush{})
	f.register(t, "phone", "auth")
	note := f.submit(t, time.Now().Add(time.Hour), time.Second)
	_, err := f.pool.Exec(t.Context(), `ALTER TABLE river_job ADD CONSTRAINT reject_push CHECK (kind <> 'notification.push')`)
	require.NoError(t, err)
	startWorker(t, f.worker)
	jobID := f.waitForJob(t, dispatchArgs{}.Kind(), note.ID)
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		job, err := f.worker.client.JobGet(t.Context(), jobID)
		if assert.NoError(collect, err) {
			assert.NotEmpty(collect, job.Errors)
		}
	}, 10*time.Second, 20*time.Millisecond)
	require.Empty(t, f.deliveryStatuses(t, note.ID))
	var jobs int
	require.NoError(t, f.pool.QueryRow(t.Context(), "SELECT count(*) FROM river_job WHERE kind = 'notification.push'").Scan(&jobs))
	require.Zero(t, jobs)

	_, err = f.pool.Exec(t.Context(), "ALTER TABLE river_job DROP CONSTRAINT reject_push")
	require.NoError(t, err)
	f.waitForDeliveries(t, note.ID, map[string]string{"phone": "accepted"})
}

func TestDeliveryDeadlineBoundsRetries(t *testing.T) {
	sender := &countPush{err: &push.Error{RetryAfter: time.Hour}}
	f := deliveryEnvironment(t, sender)
	f.register(t, "phone", "auth")
	note := f.submit(t, time.Now().Add(3*time.Second), time.Second)
	startWorker(t, f.worker)
	f.waitForDeliveries(t, note.ID, map[string]string{"phone": "expired"})
	require.EqualValues(t, 1, sender.calls.Load())
}

func TestReconciliationPersistsExhaustedPushFailure(t *testing.T) {
	f := deliveryEnvironment(t, &countPush{err: errors.New("temporary provider outage")})
	f.register(t, "phone", "auth")
	note := f.submit(t, time.Now().Add(time.Hour), time.Second)
	subs, err := f.pg.EligibleSubscriptions(t.Context(), f.pool, note.UserID, note.Kind)
	require.NoError(t, err)
	require.Len(t, subs, 1)
	require.NoError(t, pgx.BeginFunc(t.Context(), f.pool, func(tx pgx.Tx) error {
		return f.worker.queueDelivery(t.Context(), tx, note, subs[0])
	}))
	var id int64
	require.NoError(t, f.pool.QueryRow(t.Context(), "UPDATE river_job SET max_attempts = 1 WHERE kind = 'notification.push' RETURNING id").Scan(&id))
	startWorker(t, f.worker)
	f.waitForState(t, id, "discarded")
	reconcile, err := f.worker.client.Insert(t.Context(), reconcileArgs{}, nil)
	require.NoError(t, err)
	f.waitForState(t, reconcile.Job.ID, "completed")
	require.Equal(t, map[string]string{"phone": "failed"}, f.deliveryStatuses(t, note.ID))
}

func TestBootstrapMaintainsOneReconciliationSchedule(t *testing.T) {
	f := deliveryEnvironment(t, &countPush{})
	second := New(Opts{Logger: slog.New(slog.DiscardHandler), Store: f.pg, Realtime: countRealtime{}, Push: &countPush{}, Directory: approvedDirectory{}})
	require.NoError(t, second.Bootstrap(t.Context(), f.pool, BootstrapOpts{Handlers: true, RealtimeWorkers: 1, PushWorkers: 1}))
	startWorker(t, f.worker)
	startWorker(t, second)
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		var reconcile, prune int
		err := f.pool.QueryRow(t.Context(), `
			SELECT count(*) FILTER (WHERE kind = 'notification.reconcile'),
			       count(*) FILTER (WHERE kind = 'notification.prune_swaps')
			FROM river_job
		`).Scan(&reconcile, &prune)
		if assert.NoError(collect, err) {
			assert.Equal(collect, 1, reconcile)
			assert.Equal(collect, 1, prune)
		}
	}, 10*time.Second, 20*time.Millisecond)
}

func deliveryEnvironment(t *testing.T, sender Pusher) deliveryFixture {
	t.Helper()
	pool := testdb.Open(t)
	queries, err := store.LoadQueries()
	require.NoError(t, err)
	pg := store.New(queries)
	w := New(Opts{Logger: slog.New(slog.DiscardHandler), Store: pg, Realtime: countRealtime{}, Push: sender, Directory: approvedDirectory{}})
	require.NoError(t, w.Bootstrap(t.Context(), pool, BootstrapOpts{
		Migrations: migrationsDir(t), Handlers: true, RealtimeWorkers: 1, PushWorkers: 2,
		RescueAfter: 2 * time.Minute, Retention: time.Hour,
	}))
	return deliveryFixture{pool: pool, worker: w, pg: pg}
}

func (f deliveryFixture) register(t *testing.T, deviceID, auth string) string {
	t.Helper()
	var linkID string
	require.NoError(t, pgx.BeginFunc(t.Context(), f.pool, func(tx pgx.Tx) error {
		reg, err := f.pg.Register(t.Context(), tx, store.RegisterInput{
			DeviceID: deviceID, TokenHash: make([]byte, 32), UserID: "42",
			Wallet: "0x1111111111111111111111111111111111111111", AllowCreate: true, MaxPerUser: 10,
			Subscription: &store.SubscriptionInput{
				Endpoint: "https://push.example/" + deviceID, P256dh: "key", Auth: auth, VAPIDVersion: "v1",
			},
		})
		linkID = reg.RegistrationID
		return err
	}))
	return linkID
}

func (f deliveryFixture) submit(t *testing.T, expires time.Time, ackWait time.Duration) store.Notification {
	t.Helper()
	note := store.Notification{
		EventID: uuid.NewString(), UserID: "42", Kind: "voucher.received", Severity: "medium",
		Title: "Transfer received", Body: "You received a transfer.", DeliveryExpiresAt: expires,
	}
	return f.submitNote(t, note, ackWait)
}

func (f deliveryFixture) submitNote(t *testing.T, note store.Notification, ackWait time.Duration) store.Notification {
	t.Helper()
	require.NoError(t, pgx.BeginFunc(t.Context(), f.pool, func(tx pgx.Tx) error {
		id, inserted, err := f.pg.InsertNotification(t.Context(), tx, note)
		if err != nil {
			return err
		}
		require.True(t, inserted)
		note.ID = id
		return f.worker.Submit(t.Context(), tx, FanoutInput{NotificationID: id, AckWait: ackWait})
	}))
	return note
}

func (f deliveryFixture) waitForJob(t *testing.T, kind, notificationID string) int64 {
	t.Helper()
	var id int64
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		err := f.pool.QueryRow(t.Context(), `
			SELECT id FROM river_job WHERE kind = $1 AND args->>'notification_id' = $2
		`, kind, notificationID).Scan(&id)
		assert.NoError(collect, err)
	}, 10*time.Second, 20*time.Millisecond)
	return id
}

func (f deliveryFixture) waitForState(t *testing.T, id int64, state string) {
	t.Helper()
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		job, err := f.worker.client.JobGet(t.Context(), id)
		if assert.NoError(collect, err) {
			assert.Equal(collect, state, string(job.State))
		}
	}, 10*time.Second, 20*time.Millisecond)
}

func (f deliveryFixture) waitForDeliveries(t *testing.T, notificationID string, want map[string]string) {
	t.Helper()
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		got, err := f.loadDeliveryStatuses(t.Context(), notificationID)
		if assert.NoError(collect, err) {
			assert.Equal(collect, want, got)
		}
	}, 10*time.Second, 20*time.Millisecond)
}

func (f deliveryFixture) deliveryStatuses(t *testing.T, notificationID string) map[string]string {
	t.Helper()
	statuses, err := f.loadDeliveryStatuses(t.Context(), notificationID)
	require.NoError(t, err)
	return statuses
}

func (f deliveryFixture) loadDeliveryStatuses(ctx context.Context, notificationID string) (map[string]string, error) {
	rows, err := f.pool.Query(ctx, `
		SELECT l.device_id, d.status FROM notification_deliveries d
		JOIN notification_device_links l ON l.id = d.device_link_id
		WHERE d.notification_id = $1
	`, notificationID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	statuses := make(map[string]string)
	for rows.Next() {
		var device, status string
		if err := rows.Scan(&device, &status); err != nil {
			return nil, err
		}
		statuses[device] = status
	}
	return statuses, rows.Err()
}
