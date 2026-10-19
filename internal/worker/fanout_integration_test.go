//go:build integration

package worker

import (
	"context"
	"errors"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cosmo-local-credit/clc-notifications/internal/core"
	"github.com/cosmo-local-credit/clc-notifications/internal/push"
	"github.com/cosmo-local-credit/clc-notifications/internal/store"
	"github.com/wafer-labs/cyclone"
	"github.com/wafer-labs/cyclone/cyclonetest"
)

type (
	countRealtime struct {
		count     int
		published *atomic.Int32
	}

	approvedDirectory struct{}

	idlePush struct{}
)

func TestFanoutAbsentSubscriberCompletes(t *testing.T) {
	env, runID := submitFanout(t, countRealtime{count: 0})
	status := env.RunUntilComplete(runID)
	if status.State != cyclone.RunCompleted {
		t.Fatalf("state = %s", status.State)
	}
}

func TestFanoutPresentSubscriberWaitsForDisplay(t *testing.T) {
	env, runID := submitFanout(t, countRealtime{count: 1})
	waitForStep(t, env, runID, "wait_any:absent,displayed", cyclone.StepWaitingSignal)
	env.ElapseWait(runID, "wait_any:absent,displayed")
	status := env.RunUntilComplete(runID)
	if status.State != cyclone.RunCompleted {
		t.Fatalf("state = %s", status.State)
	}
}

func (c countRealtime) Subscribers(context.Context, string) (int, error) { return c.count, nil }

func (c countRealtime) Publish(context.Context, string, []byte) error {
	if c.published != nil {
		c.published.Add(1)
	}
	return nil
}

func (approvedDirectory) ApprovedByAddress(context.Context, string) (core.User, error) {
	return core.User{ID: "42", Status: "APPROVED"}, nil
}

func (approvedDirectory) ApprovedByID(context.Context, string) (core.User, error) {
	return core.User{ID: "42", Address: "0x1111111111111111111111111111111111111111", Status: "APPROVED"}, nil
}

func (approvedDirectory) Token(context.Context, int, string) (core.Token, error) {
	return core.Token{}, nil
}

func (approvedDirectory) Pool(context.Context, int, string) (core.Pool, error) {
	return core.Pool{}, nil
}

func (idlePush) Send(context.Context, push.Request) (string, error) { return "", nil }

func submitFanout(t *testing.T, realtime countRealtime) (*cyclonetest.Env, cyclone.RunID) {
	t.Helper()
	env := cyclonetest.New(t,
		cyclonetest.WithAutoStart(false),
		cyclonetest.WithMaxConns(32),
		cyclonetest.WithWorkers(1),
		cyclonetest.WithTxSlots(1),
	)
	ctx := context.Background()
	queries, err := store.LoadQueries()
	if err != nil {
		t.Fatal(err)
	}
	pg := store.New(queries)
	service := New(Opts{
		Store:     pg,
		Realtime:  realtime,
		Push:      idlePush{},
		Directory: approvedDirectory{},
	})
	if err := service.Bootstrap(ctx, env.Pool(), BootstrapOpts{
		Migrations:      migrationsDir(t),
		Handlers:        true,
		TxSlots:         2,
		RealtimeWorkers: 1,
		PushWorkers:     1,
		MaxReclaims:     3,
		Retention:       time.Hour,
	}); err != nil {
		t.Fatal(err)
	}
	startCtx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- service.Start(startCtx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-errCh; err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("worker start: %v", err)
		}
	})
	tx, err := env.Pool().Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	tracked, wakeups := cyclone.TrackWakeups(tx)
	defer func() { _ = tracked.Rollback(ctx) }()
	id, created, err := pg.InsertNotification(ctx, tracked, store.Notification{
		EventID:           "0xabc:1",
		UserID:            "42",
		Kind:              "voucher.received",
		Severity:          "medium",
		Title:             "Transfer received",
		Body:              "You received a transfer.",
		DeliveryExpiresAt: time.Now().Add(time.Hour).UTC(),
	})
	if err != nil || !created {
		t.Fatalf("insert %s %v %v", id, created, err)
	}
	runID, err := service.Submit(ctx, tracked, FanoutInput{
		NotificationID: id,
		UserID:         "42",
		Severity:       "medium",
		AckWait:        15 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := pg.SetNotificationRun(ctx, tracked, id, string(runID)); err != nil {
		t.Fatal(err)
	}
	if err := tracked.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	service.PublishWakeups(ctx, wakeups)
	return env, runID
}

func waitForStep(t *testing.T, env *cyclonetest.Env, runID cyclone.RunID, node string, state cyclone.StepState) {
	t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		for _, step := range env.Steps(runID) {
			if step.Node == node && step.State == state {
				return
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("step %s did not reach %s", node, state)
}

func migrationsDir(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("caller")
	}
	return filepath.Join(filepath.Dir(file), "..", "..", "migrations")
}
