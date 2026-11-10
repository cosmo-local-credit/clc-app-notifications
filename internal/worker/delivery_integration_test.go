//go:build integration

package worker

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cosmo-local-credit/clc-notifications/internal/push"
	"github.com/cosmo-local-credit/clc-notifications/internal/store"
	"github.com/google/uuid"
	"github.com/wafer-labs/cyclone"
	"github.com/wafer-labs/cyclone/cyclonetest"
)

type (
	countPush struct {
		calls atomic.Int32
	}

	deliveryFixture struct {
		env    *cyclonetest.Env
		worker *Worker
		pg     *store.Store
	}
)

func (p *countPush) Send(context.Context, push.Request) (string, error) {
	p.calls.Add(1)
	return "accepted-by-test-provider", nil
}

func TestIndependentDeliveryFailureAndDurableOutcome(t *testing.T) {
	sender := &countPush{}
	f := deliveryEnvironment(t, sender)
	f.register(t, "good", "auth")
	f.register(t, "bad", "")
	note, runID := f.submit(t, time.Now().Add(time.Hour))
	f.env.Start()
	f.env.RunUntilComplete(runID)
	f.env.RunUntilIdle()
	if sender.calls.Load() != 1 {
		t.Fatalf("provider calls = %d", sender.calls.Load())
	}
	var badID, badRun string
	if err := f.env.Pool().QueryRow(t.Context(), `
		SELECT d.id::text, d.run_id FROM notification_deliveries d
		JOIN notification_device_links l ON l.id = d.device_link_id
		WHERE d.notification_id = $1 AND l.device_id = 'bad'
	`, note.ID).Scan(&badID, &badRun); err != nil {
		t.Fatal(err)
	}
	f.env.RequireFailed(cyclone.RunID(badRun))
	reconcile, err := f.worker.reconcile.Enqueue(t.Context(), f.env.Client(), struct{}{})
	if err != nil {
		t.Fatal(err)
	}
	f.env.RunUntilComplete(reconcile.ID())
	delivery, err := f.pg.LoadPushSend(t.Context(), f.env.Pool(), badID)
	if err != nil || delivery.Status != "failed" {
		t.Fatalf("failed delivery = %+v, %v", delivery, err)
	}
	if _, err := f.env.Client().PurgeTerminalRuns(t.Context(), 0, 100); err != nil {
		t.Fatal(err)
	}
	delivery, err = f.pg.LoadPushSend(t.Context(), f.env.Pool(), badID)
	if err != nil || delivery.Status != "failed" {
		t.Fatalf("outcome after purge = %+v, %v", delivery, err)
	}
	page, err := f.pg.InboxPage(t.Context(), f.env.Pool(), store.InboxQuery{
		UserID: "42", After: 0, Watermark: 1000, Limit: 50,
	})
	if err != nil || len(page.Messages) != 1 || page.Messages[0].PushStatus != "sent" {
		t.Fatalf("successful sibling = %+v, %v", page, err)
	}
}

func TestExpiredReplayRemainsInboxOnly(t *testing.T) {
	sender := &countPush{}
	published := &atomic.Int32{}
	f := deliveryEnvironment(t, sender)
	f.worker.realtime = countRealtime{count: 1, published: published}
	f.register(t, "phone", "auth")
	note, runID := f.submit(t, time.Now().Add(-time.Hour))
	f.env.Start()
	f.env.RunUntilComplete(runID)
	if published.Load() != 0 || sender.calls.Load() != 0 {
		t.Fatalf("expired alert sent: realtime=%d push=%d", published.Load(), sender.calls.Load())
	}
	stored, err := f.pg.LoadNotification(t.Context(), f.env.Pool(), note.ID)
	if err != nil || stored.ID != note.ID {
		t.Fatalf("replay inbox row = %+v, %v", stored, err)
	}
}

func TestDeliverySubmissionRollsBackWithCompletion(t *testing.T) {
	f := deliveryEnvironment(t, &countPush{})
	f.register(t, "phone", "auth")
	note, _ := f.submit(t, time.Now().Add(time.Hour))
	subs, err := f.pg.EligibleSubscriptions(t.Context(), f.env.Pool(), "42", "voucher.received")
	if err != nil || len(subs) != 1 {
		t.Fatalf("subscriptions = %v, %v", subs, err)
	}
	tx, err := f.env.Pool().Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	ctx := cyclonetest.NewContext(cyclonetest.WithBaseContext(t.Context()), cyclonetest.WithCompletionTx(tx))
	if err := f.worker.queueDelivery(ctx, note, subs[0]); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(t.Context()); err != nil {
		t.Fatal(err)
	}
	var deliveries, runs int
	if err := f.env.Pool().QueryRow(t.Context(), `SELECT count(*) FROM notification_deliveries`).Scan(&deliveries); err != nil {
		t.Fatal(err)
	}
	if err := f.env.Pool().QueryRow(t.Context(), `SELECT count(*) FROM cyclone_v_runs WHERE workflow = 'notification.delivery'`).Scan(&runs); err != nil {
		t.Fatal(err)
	}
	if deliveries != 0 || runs != 0 {
		t.Fatalf("rolled-back deliveries=%d runs=%d", deliveries, runs)
	}
}

func TestDeliveryDeadlineBoundsRetries(t *testing.T) {
	sender := &countPush{}
	f := deliveryEnvironment(t, sender)
	f.register(t, "phone", "auth")
	note, fanoutID := f.submit(t, time.Now().Add(time.Hour))
	f.env.FailNext("notification.push", 100, errors.New("temporary provider outage"))
	f.env.Start()
	f.env.RunUntilComplete(fanoutID)
	var runID string
	if err := f.env.Pool().QueryRow(t.Context(), `SELECT run_id FROM notification_deliveries WHERE notification_id = $1`, note.ID).Scan(&runID); err != nil {
		t.Fatal(err)
	}
	f.env.Stop()
	f.env.AdvanceTime(2 * time.Hour)
	f.env.Start()
	status := f.env.RunUntilComplete(cyclone.RunID(runID))
	if status.State != cyclone.RunFailed || status.ErrorKind != cyclone.ErrorKindDeadline {
		t.Fatalf("deadline outcome = %+v", status)
	}
	if sender.calls.Load() != 0 {
		t.Fatalf("provider called after deadline: %d", sender.calls.Load())
	}
}

func TestBootstrapMaintainsOneReconciliationSchedule(t *testing.T) {
	f := deliveryEnvironment(t, &countPush{})
	for range 2 {
		w := New(Opts{Store: f.pg, Realtime: countRealtime{}, Push: &countPush{}, Directory: approvedDirectory{}})
		if err := w.Bootstrap(t.Context(), f.env.Pool(), BootstrapOpts{
			Migrations: migrationsDir(t), Handlers: true, TxSlots: 2, RealtimeWorkers: 1,
			PushWorkers: 1, MaxReclaims: 3, Retention: time.Hour,
		}); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := w.Shutdown(context.Background()); err != nil {
				t.Error(err)
			}
		})
	}
	schedules, err := f.env.Client().Schedules(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]int{}
	for _, schedule := range schedules {
		got[schedule.ID]++
	}
	if got["notification.reconcile"] != 1 || got["notification.prune_swaps"] != 1 || len(schedules) != 2 {
		t.Fatalf("schedules = %+v", schedules)
	}
}

func deliveryEnvironment(t *testing.T, sender Pusher) deliveryFixture {
	t.Helper()
	queries, err := store.LoadQueries()
	if err != nil {
		t.Fatal(err)
	}
	pg := store.New(queries)
	w := New(Opts{Store: pg, Realtime: countRealtime{}, Push: sender, Directory: approvedDirectory{}})
	env := cyclonetest.New(t, cyclonetest.WithAutoStart(false), cyclonetest.WithMaxConns(32),
		cyclonetest.WithWorkers(1), cyclonetest.WithTxSlots(2),
		cyclonetest.WithClientOptions(cyclone.WithWorkerQueues(map[string]int{"realtime": 1, "push": 2, "maintenance": 1})))
	for _, handler := range []cyclone.Handler{w.tryInApp, w.dispatch, w.sendPush, w.reconcile} {
		env.Mux().Register(handler)
	}
	w.pool = env.Pool()
	w.client = env.Client()
	if err := store.Migrate(t.Context(), env.Pool(), migrationsDir(t)); err != nil {
		t.Fatal(err)
	}
	return deliveryFixture{env: env, worker: w, pg: pg}
}

func (f deliveryFixture) register(t *testing.T, deviceID, auth string) {
	t.Helper()
	tx, err := f.env.Pool().Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	_, err = f.pg.Register(t.Context(), tx, store.RegisterInput{
		DeviceID: deviceID, TokenHash: make([]byte, 32), UserID: "42",
		Wallet: "0x1111111111111111111111111111111111111111", AllowCreate: true, MaxPerUser: 10,
		Subscription: &store.SubscriptionInput{
			Endpoint: "https://push.example/" + deviceID, P256dh: "key", Auth: auth, VAPIDVersion: "v1",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func (f deliveryFixture) submit(t *testing.T, expires time.Time) (store.Notification, cyclone.RunID) {
	t.Helper()
	tx, err := f.env.Pool().Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	note := store.Notification{
		EventID: uuid.NewString(), UserID: "42", Kind: "voucher.received", Severity: "medium",
		Title: "Transfer received", Body: "You received a transfer.", DeliveryExpiresAt: expires,
	}
	id, inserted, err := f.pg.InsertNotification(t.Context(), tx, note)
	if err != nil || !inserted {
		t.Fatalf("notification insert = %v, %v", inserted, err)
	}
	note.ID = id
	runID, err := f.worker.Submit(t.Context(), tx, FanoutInput{
		NotificationID: id, UserID: "42", Severity: "medium", AckWait: 15 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := f.pg.SetNotificationRun(t.Context(), tx, id, string(runID)); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	return note, runID
}
