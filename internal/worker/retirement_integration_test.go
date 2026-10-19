//go:build integration

package worker

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cosmo-local-credit/clc-notifications/internal/store"
	"github.com/wafer-labs/cyclone"
	"github.com/wafer-labs/cyclone/cyclonetest"
)

func TestRetiredSwapFanoutCompletesWithoutRetry(t *testing.T) {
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
		Realtime:  countRealtime{count: 1},
		Push:      idlePush{},
		Directory: approvedDirectory{},
	})
	if err := service.Bootstrap(ctx, env.Pool(), BootstrapOpts{
		Migrations: migrationsDir(t), Handlers: true, TxSlots: 2,
		RealtimeWorkers: 1, PushWorkers: 1, MaxReclaims: 3, Retention: time.Hour,
	}); err != nil {
		t.Fatal(err)
	}
	tx, err := env.Pool().Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	tracked, wakeups := cyclone.TrackWakeups(tx)
	defer func() { _ = tracked.Rollback(ctx) }()
	id, created, err := pg.InsertNotification(ctx, tracked, store.Notification{
		EventID: "0xswap:1", UserID: "42", Kind: "swap.completed", Severity: "low",
		Title: "Swap completed", Body: "Your swap completed.",
		DeliveryExpiresAt: time.Now().Add(time.Hour).UTC(),
	})
	if err != nil || !created {
		t.Fatalf("insert %s %v %v", id, created, err)
	}
	runID, err := service.Submit(ctx, tracked, FanoutInput{
		NotificationID: id, UserID: "42", Severity: "low", AckWait: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := tracked.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	service.PublishWakeups(ctx, wakeups)
	delivery, err := service.delivery.Submit(ctx, service.Client(), DeliveryInput{
		DeliveryID: "11111111-1111-1111-1111-111111111111",
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, stmt := range readMigrationUp(t, "003_retire_swap_notifications.sql") {
		if _, err := env.Pool().Exec(ctx, stmt); err != nil {
			t.Fatalf("retire: %v", err)
		}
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
	fanout := env.RunUntilComplete(runID)
	if fanout.State != cyclone.RunCompleted {
		t.Fatalf("fanout = %s", fanout.State)
	}
	push := env.RunUntilComplete(delivery.ID())
	if push.State != cyclone.RunCompleted {
		t.Fatalf("push = %s", push.State)
	}
	for _, run := range []cyclone.RunID{runID, delivery.ID()} {
		for _, step := range env.Steps(run) {
			if step.Attempts != 0 {
				t.Fatalf("run %s retried %+v", run, step)
			}
		}
	}
	inApp, err := cyclone.OutputNode[InAppResult](ctx, service.Client(), runID, "in_app")
	if err != nil || inApp.Reason != "retired" {
		t.Fatalf("in_app = %+v, %v", inApp, err)
	}
	dispatched, err := cyclone.OutputNode[DispatchResult](ctx, service.Client(), runID, "dispatch")
	if err != nil || dispatched.Reason != "retired" {
		t.Fatalf("dispatch = %+v, %v", dispatched, err)
	}
}

func readMigrationUp(t *testing.T, name string) []string {
	t.Helper()
	body, err := os.ReadFile(filepath.Join(migrationsDir(t), name))
	if err != nil {
		t.Fatal(err)
	}
	up, _, found := strings.Cut(string(body), "---- create above / drop below ----")
	if !found {
		t.Fatal("migration separator")
	}
	var statements []string
	for _, part := range strings.Split(up, ";") {
		stmt := strings.TrimSpace(part)
		if stmt == "" {
			continue
		}
		statements = append(statements, stmt)
	}
	return statements
}
