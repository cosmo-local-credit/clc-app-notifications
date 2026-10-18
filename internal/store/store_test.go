package store

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/wafer-labs/cyclone"
)

func TestLoadQueries(t *testing.T) {
	queries, err := LoadQueries()
	if err != nil {
		t.Fatal(err)
	}
	if queries.InsertNotification == "" || queries.LockUser == "" || queries.ChangesAfter == "" {
		t.Fatal("named queries are empty")
	}
}

func TestInsertDedupesAndHonorsTombstone(t *testing.T) {
	pg, pool := openStore(t)
	ctx := context.Background()
	note := Notification{
		EventID:           "0xabc:1",
		UserID:            "42",
		Kind:              "voucher.received",
		Severity:          "medium",
		Title:             "Transfer received",
		Body:              "You received a transfer.",
		DeliveryExpiresAt: time.Now().Add(time.Hour).UTC(),
	}
	tx := begin(t, pool)
	id, created, err := pg.InsertNotification(ctx, tx, note)
	if err != nil || !created || id == "" {
		t.Fatalf("insert = %s %v %v", id, created, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	tx = begin(t, pool)
	_, created, err = pg.InsertNotification(ctx, tx, note)
	if err != nil || created {
		t.Fatalf("duplicate created=%v err=%v", created, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO notification_tombstones (event_id, user_id) VALUES ($1, $2)`, "0xdef:1", "42"); err != nil {
		t.Fatal(err)
	}
	note.EventID = "0xdef:1"
	tx = begin(t, pool)
	_, created, err = pg.InsertNotification(ctx, tx, note)
	if err != nil || created {
		t.Fatalf("tombstone created=%v err=%v", created, err)
	}
	_ = tx.Rollback(ctx)
}

func TestDeliveryStatusAndRevisionAtomic(t *testing.T) {
	pg, pool := openStore(t)
	ctx := t.Context()
	tx := begin(t, pool)
	reg, err := pg.Register(ctx, tx, RegisterInput{
		DeviceID: "phone", TokenHash: bytes32(7), UserID: "42", Wallet: "0xabc", AllowCreate: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	id, _, err := pg.InsertNotification(ctx, tx, Notification{
		EventID: "event:1", UserID: "42", Kind: "voucher.received", Severity: "medium",
		Title: "Transfer received", Body: "Transfer received.", DeliveryExpiresAt: time.Now().Add(time.Hour),
	})
	if err != nil {
		t.Fatal(err)
	}
	deliveryID, _, err := pg.InsertDelivery(ctx, tx, id, "target", reg.RegistrationID, time.Now().Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	head, err := pg.SyncHead(ctx, pool, "42")
	if err != nil {
		t.Fatal(err)
	}
	original := pg.q.BumpRevision
	pg.q.BumpRevision = "SELECT missing_notification_revision"
	tx = begin(t, pool)
	if err := pg.RecordAccepted(ctx, tx, deliveryID, "provider-id"); err == nil {
		t.Fatal("revision failure was hidden")
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	pg.q.BumpRevision = original
	var status string
	if err := pool.QueryRow(ctx, `SELECT status FROM notification_deliveries WHERE id = $1`, deliveryID).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != "queued" {
		t.Fatalf("rolled-back status = %q", status)
	}
	tx = begin(t, pool)
	if err := pg.RecordAccepted(ctx, tx, deliveryID, "provider-id"); err != nil {
		t.Fatal(err)
	}
	if err := pg.RecordDeliveryStatus(ctx, tx, deliveryID, "expired"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	next, err := pg.SyncHead(ctx, pool, "42")
	if err != nil || next != head+1 {
		t.Fatalf("revision transition %d -> %d: %v", head, next, err)
	}
	if err := pool.QueryRow(ctx, `SELECT status FROM notification_deliveries WHERE id = $1`, deliveryID).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != "accepted" {
		t.Fatalf("accepted delivery changed to %q", status)
	}
}

func TestRegisterOwnerChangeAndInbox(t *testing.T) {
	pg, pool := openStore(t)
	ctx := context.Background()
	hash := bytes32(7)
	tx := begin(t, pool)
	first, err := pg.Register(ctx, tx, RegisterInput{
		DeviceID: "phone", TokenHash: hash, UserID: "1", Wallet: "0xabc",
		MaxPerUser: 10, AllowCreate: true, ClearDisabled: true,
	})
	if err != nil || !first.Created || first.Generation != 1 || first.SubscriptionStatus != "none" {
		t.Fatalf("first = %+v, %v", first, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	tx = begin(t, pool)
	second, err := pg.Register(ctx, tx, RegisterInput{
		DeviceID: "phone", TokenHash: hash, UserID: "2", Wallet: "0xdef",
		MaxPerUser: 10, AllowCreate: true, ClearDisabled: true,
	})
	if err != nil || second.Generation != 2 || second.UserID != "2" {
		t.Fatalf("second = %+v, %v", second, err)
	}
	if err := pg.Disable(ctx, tx, "phone", first.RegistrationID, hash); err != nil {
		t.Fatal(err)
	}
	active, err := pg.ActiveLinkForDevice(ctx, tx, "phone", hash)
	if err != nil || active.ID != second.RegistrationID || active.Revoked {
		t.Fatalf("active = %+v, %v", active, err)
	}
	note := Notification{
		EventID: "0xabc:2", UserID: "2", Kind: "voucher.received", Severity: "medium",
		Title: "Transfer received", Body: "You received a transfer.",
		DeliveryExpiresAt: time.Now().Add(time.Hour).UTC(),
	}
	id, created, err := pg.InsertNotification(ctx, tx, note)
	if err != nil || !created {
		t.Fatalf("note = %s %v %v", id, created, err)
	}
	head, err := pg.SyncHead(ctx, tx, "2")
	if err != nil || head < 1 {
		t.Fatalf("head = %d %v", head, err)
	}
	page, err := pg.InboxPage(ctx, tx, InboxQuery{
		UserID: "2", DeviceID: "phone", LinkID: second.RegistrationID,
		After: 0, Watermark: head, Limit: 50,
	})
	if err != nil {
		t.Fatal(err)
	}
	if page.HasMore || len(page.Messages) != 1 || page.Messages[0].PushStatus != "not_attempted" || page.Messages[0].NotificationID != id {
		t.Fatalf("page = %+v", page)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

func openStore(t *testing.T) (*Store, *pgxpool.Pool) {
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
	if err := cyclone.Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if err := Migrate(ctx, pool, migrationsDir(t)); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		TRUNCATE TABLE
			notification_changes,
			notification_sync_heads,
			notification_receipts,
			notification_deliveries,
			notification_push_subscriptions,
			notification_device_links,
			notification_devices,
			notifications,
			notification_tombstones
		RESTART IDENTITY CASCADE`); err != nil {
		t.Fatal(err)
	}
	queries, err := LoadQueries()
	if err != nil {
		t.Fatal(err)
	}
	return New(queries), pool
}

func begin(t *testing.T, pool *pgxpool.Pool) pgx.Tx {
	t.Helper()
	tx, err := pool.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	return tx
}

func bytes32(fill byte) []byte {
	raw := make([]byte, 32)
	for i := range raw {
		raw[i] = fill
	}
	return raw
}

func migrationsDir(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("caller")
	}
	return filepath.Join(filepath.Dir(file), "..", "..", "migrations")
}
