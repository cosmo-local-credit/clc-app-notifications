package bridge

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/cosmo-local-credit/clc-notifications/internal/core"
	"github.com/cosmo-local-credit/clc-notifications/internal/policy"
	"github.com/cosmo-local-credit/clc-notifications/internal/store"
	"github.com/cosmo-local-credit/clc-notifications/internal/util"
	"github.com/cosmo-local-credit/clc-notifications/internal/worker"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
)

type (
	bridgeFixture struct {
		bridge   *Bridge
		pool     *pgxpool.Pool
		attempts int
		seq      int
	}

	memoryDirectory struct {
		users map[string]core.User
		pools map[string]core.Pool
	}
)

const (
	addrPool  = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	addrUser  = "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	addrOther = "0xcccccccccccccccccccccccccccccccccccccccc"
	addrOwner = "0xdddddddddddddddddddddddddddddddddddddddd"
	addrFee   = "0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
	addrToken = "0x1111111111111111111111111111111111111111"
)

func TestPoolPayoutSuppression(t *testing.T) {
	fx := openBridge(t)
	t.Run("swap before transfers", func(t *testing.T) {
		tx := fx.fresh(t)
		fx.deliver(t, subjectSwap, 1, swapBody(tx, addrUser, 4))
		fx.deliver(t, subjectTransfer, 1, transferBody(tx, 0, addrUser, addrPool))
		fx.deliver(t, subjectTransfer, 1, transferBody(tx, 1, addrPool, addrFee))
		fx.deliver(t, subjectTransfer, 1, transferBody(tx, 2, addrPool, addrUser))
		fx.deliver(t, subjectSwap, 2, swapBody(tx, addrUser, 4))
		if n := fx.notes(t); n != 0 {
			t.Fatalf("notifications = %d", n)
		}
		if n := fx.swaps(t, tx); n != 1 {
			t.Fatalf("swap rows = %d", n)
		}
	})
	t.Run("transfers before swap", func(t *testing.T) {
		tx := fx.fresh(t)
		fx.deliver(t, subjectTransfer, 1, transferBody(tx, 0, addrUser, addrPool))
		fx.deliver(t, subjectTransfer, 1, transferBody(tx, 1, addrPool, addrFee))
		fx.deliver(t, subjectTransfer, 1, transferBody(tx, 2, addrPool, addrUser))
		if n := fx.notes(t); n != 0 {
			t.Fatalf("early notifications = %d", n)
		}
		fx.deliver(t, subjectSwap, 1, swapBody(tx, addrUser, 4))
		fx.deliver(t, subjectTransfer, 2, transferBody(tx, 2, addrPool, addrUser))
		if n := fx.notes(t); n != 0 {
			t.Fatalf("notifications = %d", n)
		}
		if n := fx.swaps(t, tx); n != 1 {
			t.Fatalf("swap rows = %d", n)
		}
	})
	t.Run("other recipient", func(t *testing.T) {
		tx := fx.fresh(t)
		fx.deliver(t, subjectSwap, 1, swapBody(tx, addrUser, 4))
		fx.deliver(t, subjectTransfer, 1, transferBody(tx, 2, addrPool, addrOther))
		if ids := fx.recipients(t); len(ids) != 1 || ids[0] != "8" {
			t.Fatalf("recipients = %v", ids)
		}
	})
	t.Run("owner withdrawal", func(t *testing.T) {
		tx := fx.fresh(t)
		fx.deliver(t, subjectTransfer, 1, transferBody(tx, 1, addrPool, addrOwner))
		if n := fx.notes(t); n != 0 {
			t.Fatalf("notifications = %d", n)
		}
	})
	t.Run("no swap event", func(t *testing.T) {
		tx := fx.fresh(t)
		body := transferBody(tx, 1, addrPool, addrUser)
		for delivered := 1; delivered < fx.attempts; delivered++ {
			fx.deliver(t, subjectTransfer, delivered, body)
			if n := fx.notes(t); n != 0 {
				t.Fatalf("delivery %d created %d notifications", delivered, n)
			}
		}
		fx.deliver(t, subjectTransfer, fx.attempts, body)
		if ids := fx.recipients(t); len(ids) != 1 || ids[0] != "7" {
			t.Fatalf("recipients = %v", ids)
		}
	})
	t.Run("non-pool transfer", func(t *testing.T) {
		tx := fx.fresh(t)
		fx.deliver(t, subjectTransfer, 1, transferBody(tx, 1, addrUser, addrOther))
		if ids := fx.recipients(t); len(ids) != 1 || ids[0] != "8" {
			t.Fatalf("recipients = %v", ids)
		}
	})
}

func TestTransferAndRiverJobCommitTogether(t *testing.T) {
	fx := openBridge(t)
	tx := fx.fresh(t)
	body := transferBody(tx, 1, addrUser, addrOther)
	if _, err := fx.pool.Exec(t.Context(), `ALTER TABLE river_job ADD CONSTRAINT reject_tracker_job CHECK (kind <> 'notification.in_app')`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := fx.pool.Exec(context.Background(), `ALTER TABLE river_job DROP CONSTRAINT IF EXISTS reject_tracker_job`); err != nil {
			t.Error(err)
		}
	})
	fx.deliver(t, subjectTransfer, 1, body)
	if n := fx.notes(t); n != 0 {
		t.Fatalf("failed enqueue created %d notifications", n)
	}
	if _, err := fx.pool.Exec(t.Context(), `ALTER TABLE river_job DROP CONSTRAINT reject_tracker_job`); err != nil {
		t.Fatal(err)
	}
	fx.deliver(t, subjectTransfer, 2, body)
	fx.deliver(t, subjectTransfer, 3, body)
	var jobs int
	if err := fx.pool.QueryRow(t.Context(), `
		SELECT count(*) FROM river_job j
		JOIN notifications n ON n.id::text = j.args->>'notification_id'
		WHERE j.kind = 'notification.in_app'
	`).Scan(&jobs); err != nil {
		t.Fatal(err)
	}
	if n := fx.notes(t); n != 1 || jobs != 1 {
		t.Fatalf("after replay: notifications = %d, jobs = %d", n, jobs)
	}
}

func (m memoryDirectory) ApprovedByAddress(_ context.Context, address string) (core.User, error) {
	user, ok := m.users[strings.ToLower(address)]
	if !ok {
		return core.User{}, core.ErrNotFound
	}
	return user, nil
}

func (m memoryDirectory) ApprovedByID(context.Context, string) (core.User, error) {
	return core.User{}, core.ErrNotFound
}

func (m memoryDirectory) Token(context.Context, int, string) (core.Token, error) {
	return core.Token{}, nil
}

func (m memoryDirectory) Pool(_ context.Context, _ int, address string) (core.Pool, error) {
	pool, ok := m.pools[strings.ToLower(address)]
	if !ok {
		return core.Pool{}, nil
	}
	return pool, nil
}

func openBridge(t *testing.T) bridgeFixture {
	t.Helper()
	dsn := os.Getenv("NOTIFICATIONS_TEST_DSN")
	if dsn == "" {
		t.Skip("NOTIFICATIONS_TEST_DSN is not set")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	queries, err := store.LoadQueries()
	if err != nil {
		t.Fatal(err)
	}
	pg := store.New(queries)
	directory := memoryDirectory{
		users: map[string]core.User{
			addrUser:  {ID: "7", Address: addrUser, Status: "APPROVED"},
			addrOther: {ID: "8", Address: addrOther, Status: "APPROVED"},
			addrOwner: {ID: "9", Address: addrOwner, Status: "APPROVED"},
		},
		pools: map[string]core.Pool{
			addrPool: {Address: addrPool, Owner: addrOwner, Known: true},
		},
	}
	workers := worker.New(worker.Opts{Logger: slog.New(slog.DiscardHandler), Store: pg, Directory: directory})
	if err := workers.Bootstrap(ctx, pool, worker.BootstrapOpts{Migrations: bridgeMigrations(t)}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := workers.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	rules := policy.New(util.PolicyConfig{
		ClockSkew:       time.Minute,
		VoucherReceived: util.KindPolicy{DisplayWait: 15 * time.Second, AlertLifetime: time.Hour},
	})
	attempts := 3
	service := New(slog.New(slog.DiscardHandler), pool, pg, directory, workers, rules, Config{
		ChainID: 100, SwapWait: time.Second, SwapWaitAttempts: attempts,
		ResolveNak: time.Second, DBNak: time.Second,
	})
	service.now = func() time.Time { return time.Unix(1_700_000_000, 0).UTC() }
	fx := bridgeFixture{bridge: service, pool: pool, attempts: attempts}
	fx.fresh(t)
	return fx
}

func (fx *bridgeFixture) fresh(t *testing.T) string {
	t.Helper()
	if _, err := fx.pool.Exec(context.Background(), `
		TRUNCATE TABLE
			notification_changes,
			notification_sync_heads,
			notification_receipts,
			notification_deliveries,
			notification_push_subscriptions,
			notification_device_links,
			notification_devices,
			notifications,
			notification_tombstones,
			river_job,
			pool_swaps
		RESTART IDENTITY CASCADE`); err != nil {
		t.Fatal(err)
	}
	fx.seq++
	return fmt.Sprintf("0x%064x", fx.seq)
}

func (fx bridgeFixture) deliver(t *testing.T, subject string, delivered int, body string) {
	t.Helper()
	msg := &nats.Msg{
		Subject: subject,
		Reply:   fmt.Sprintf("$JS.ACK.TRACKER.clc.%d.1.1.1.0", delivered),
		Sub:     &nats.Subscription{},
		Data:    []byte(body),
	}
	fx.bridge.Handle(context.Background(), msg)
}

func (fx bridgeFixture) notes(t *testing.T) int {
	t.Helper()
	var n int
	if err := fx.pool.QueryRow(context.Background(), `SELECT count(*) FROM notifications`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func (fx bridgeFixture) recipients(t *testing.T) []string {
	t.Helper()
	rows, err := fx.pool.Query(context.Background(), `SELECT user_id FROM notifications ORDER BY user_id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return ids
}

func (fx bridgeFixture) swaps(t *testing.T, txHash string) int {
	t.Helper()
	var n int
	err := fx.pool.QueryRow(context.Background(), `SELECT count(*) FROM pool_swaps WHERE tx_hash = $1`, strings.ToLower(txHash)).Scan(&n)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func transferBody(txHash string, index int, from, to string) string {
	return fmt.Sprintf(`{
		"block": 1,
		"contractAddress": "%s",
		"success": true,
		"timestamp": 1700000000,
		"transactionHash": "%s",
		"transactionType": "TOKEN_TRANSFER",
		"payload": {"from": "%s", "to": "%s", "value": "100"},
		"index": %d
	}`, addrToken, txHash, from, to, index)
}

func swapBody(txHash, initiator string, index int) string {
	return fmt.Sprintf(`{
		"block": 1,
		"contractAddress": "%s",
		"success": true,
		"timestamp": 1700000000,
		"transactionHash": "%s",
		"transactionType": "POOL_SWAP",
		"payload": {
			"initiator": "%s",
			"tokenIn": "%s",
			"tokenOut": "%s",
			"amountIn": "5",
			"amountOut": "9"
		},
		"index": %d
	}`, addrPool, txHash, initiator, addrToken, addrOther, index)
}

func bridgeMigrations(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("caller")
	}
	return filepath.Join(filepath.Dir(file), "..", "..", "migrations")
}
