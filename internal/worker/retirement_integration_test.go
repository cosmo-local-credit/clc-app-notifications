//go:build integration

package worker

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cosmo-local-credit/clc-notifications/internal/store"
	"github.com/stretchr/testify/require"
)

func TestRetiredSwapFanoutCompletesWithoutRetry(t *testing.T) {
	sender := &countPush{}
	f := deliveryEnvironment(t, sender)
	f.worker.realtime = countRealtime{count: 1}
	note := f.submitNote(t, store.Notification{
		EventID: "0xswap:1", UserID: "42", Kind: "swap.completed", Severity: "low",
		Title: "Swap completed", Body: "Your swap completed.",
		DeliveryExpiresAt: time.Now().Add(time.Hour),
	}, time.Second)
	inAppID := f.waitForJob(t, FanoutInput{}.Kind(), note.ID)
	dispatched, err := f.worker.client.Insert(t.Context(), dispatchArgs{NotificationID: note.ID}, nil)
	require.NoError(t, err)
	delivery, err := f.worker.client.Insert(t.Context(), deliveryArgs{
		DeliveryID: "11111111-1111-1111-1111-111111111111",
	}, nil)
	require.NoError(t, err)
	for _, stmt := range readMigrationUp(t, "003_retire_swap_notifications.sql") {
		_, err := f.pool.Exec(t.Context(), stmt)
		require.NoError(t, err)
	}

	startWorker(t, f.worker)
	for _, id := range []int64{inAppID, dispatched.Job.ID, delivery.Job.ID} {
		f.waitForState(t, id, "completed")
		job, err := f.worker.client.JobGet(t.Context(), id)
		require.NoError(t, err)
		require.Equal(t, 1, job.Attempt)
	}
	require.Zero(t, sender.calls.Load())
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
