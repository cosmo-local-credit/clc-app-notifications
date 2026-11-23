//go:build integration

package worker

import (
	"context"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cosmo-local-credit/clc-notifications/internal/core"
	"github.com/cosmo-local-credit/clc-notifications/internal/store"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

type (
	countRealtime struct {
		count     int
		published *atomic.Int32
	}

	approvedDirectory struct{}
)

func TestFanoutAbsentSubscriberDispatchesImmediately(t *testing.T) {
	sender := &countPush{}
	f := deliveryEnvironment(t, sender)
	f.register(t, "phone", "auth")
	note := f.submit(t, time.Now().Add(time.Hour), time.Hour)
	startWorker(t, f.worker)
	f.waitForDeliveries(t, note.ID, map[string]string{"phone": "accepted"})
	require.EqualValues(t, 1, sender.calls.Load())
}

func TestFanoutPresentSubscriberWaitsForDisplay(t *testing.T) {
	for _, tc := range []struct {
		name    string
		shown   bool
		handled bool
	}{
		{name: "shown ACK suppresses fallback", shown: true},
		{name: "handled-in-app ACK suppresses fallback", handled: true},
		{name: "received-only ACK allows fallback"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sender := &countPush{}
			published := &atomic.Int32{}
			f := deliveryEnvironment(t, sender)
			f.worker.realtime = countRealtime{count: 1, published: published}
			link := f.register(t, "phone", "auth")
			note := f.submit(t, time.Now().Add(time.Hour), 2*time.Second)
			startWorker(t, f.worker)
			dispatchID := f.waitForJob(t, dispatchArgs{}.Kind(), note.ID)
			require.Zero(t, sender.calls.Load())
			require.EqualValues(t, 1, published.Load())
			require.NoError(t, pgx.BeginFunc(t.Context(), f.pool, func(tx pgx.Tx) error {
				return f.pg.RecordReceipt(t.Context(), tx, store.ReceiptInput{
					NotificationID: note.ID,
					RegistrationID: link,
					DeviceID:       "phone",
					TokenHash:      make([]byte, 32),
					Received:       true,
					Shown:          tc.shown,
					HandledInApp:   tc.handled,
				})
			}))
			f.waitForState(t, dispatchID, "completed")
			job, err := f.worker.client.JobGet(t.Context(), dispatchID)
			require.NoError(t, err)
			require.NotNil(t, job.AttemptedAt)
			require.False(t, job.AttemptedAt.Before(job.ScheduledAt), "dispatch preceded the display deadline")
			if tc.shown || tc.handled {
				require.Empty(t, f.deliveryStatuses(t, note.ID))
				require.Zero(t, sender.calls.Load())
			} else {
				f.waitForDeliveries(t, note.ID, map[string]string{"phone": "accepted"})
				require.EqualValues(t, 1, sender.calls.Load())
			}
		})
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

func startWorker(t *testing.T, w *Worker) {
	t.Helper()
	require.NoError(t, w.Start(context.Background()))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, w.Shutdown(ctx))
	})
}

func migrationsDir(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("caller")
	}
	return filepath.Join(filepath.Dir(file), "..", "..", "migrations")
}
