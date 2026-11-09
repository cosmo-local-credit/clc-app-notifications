package store

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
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

func TestRetirementRemovesSwapsAndKeepsVouchers(t *testing.T) {
	pg, pool := openStore(t)
	ctx := context.Background()
	tx := begin(t, pool)
	reg, err := pg.Register(ctx, tx, RegisterInput{
		DeviceID: "phone", TokenHash: bytes32(7), UserID: "10", Wallet: "0xabc", AllowCreate: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	voucher := insertNote(t, pg, tx, "10", "voucher.received", "0xaaa:1", time.Unix(1_700_000_100, 0))
	older := insertNote(t, pg, tx, "10", "swap.completed", "0xswap:1", time.Unix(1_700_000_200, 0))
	newer := insertNote(t, pg, tx, "10", "swap.completed", "0xswap:2", time.Unix(1_700_000_300, 0))
	other := insertNote(t, pg, tx, "11", "swap.completed", "0xswap:3", time.Unix(1_700_000_100, 0))
	if _, _, err := pg.InsertDelivery(ctx, tx, older, "target", reg.RegistrationID, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO notification_receipts (notification_id, device_link_id)
		VALUES ($1, $2)
	`, older, reg.RegistrationID); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	for _, stmt := range migrationUp(t, "003_retire_swap_notifications.sql") {
		if _, err := pool.Exec(ctx, stmt); err != nil {
			t.Fatalf("retire: %v\n%s", err, stmt)
		}
	}
	var swaps, vouchers, tombstones, deliveries, receipts int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM notifications WHERE kind = 'swap.completed'`).Scan(&swaps); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM notifications WHERE id = $1`, voucher).Scan(&vouchers); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM notification_tombstones`).Scan(&tombstones); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM notification_deliveries`).Scan(&deliveries); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM notification_receipts`).Scan(&receipts); err != nil {
		t.Fatal(err)
	}
	if swaps != 0 || vouchers != 1 || tombstones != 3 || deliveries != 0 || receipts != 0 {
		t.Fatalf("swaps=%d vouchers=%d tombstones=%d deliveries=%d receipts=%d", swaps, vouchers, tombstones, deliveries, receipts)
	}
	assertDeletion := func(userID, id string, revision int64) {
		t.Helper()
		var deleted bool
		err := pool.QueryRow(ctx, `
			SELECT deleted FROM notification_changes
			WHERE user_id = $1 AND notification_id = $2 AND revision = $3
		`, userID, id, revision).Scan(&deleted)
		if err != nil || !deleted {
			t.Fatalf("change %s %s rev %d deleted=%v err=%v", userID, id, revision, deleted, err)
		}
	}
	assertDeletion("10", older, 4)
	assertDeletion("10", newer, 5)
	assertDeletion("11", other, 2)
	page, err := pg.InboxPage(ctx, pool, InboxQuery{UserID: "10", After: 0, Watermark: 5, Limit: 50})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Messages) != 1 || page.Messages[0].NotificationID != voucher || page.Messages[0].Kind != "voucher.received" {
		t.Fatalf("messages = %+v", page.Messages)
	}
	if len(page.Deletions) != 2 {
		t.Fatalf("deletions = %+v", page.Deletions)
	}
	deleted := map[string]bool{}
	for _, row := range page.Deletions {
		deleted[row.NotificationID] = true
		if row.NotificationID == voucher {
			t.Fatal("voucher deleted")
		}
	}
	if !deleted[older] || !deleted[newer] {
		t.Fatalf("deletions = %+v", page.Deletions)
	}
	tx = begin(t, pool)
	_, created, err := pg.InsertNotification(ctx, tx, Notification{
		EventID: "0xswap:1", UserID: "10", Kind: "swap.completed", Severity: "low",
		Title: "Swap completed", Body: "Your swap completed.", DeliveryExpiresAt: time.Now().Add(time.Hour),
	})
	if err != nil || created {
		t.Fatalf("replay created=%v err=%v", created, err)
	}
	_ = tx.Rollback(ctx)
}

func insertNote(t *testing.T, pg *Store, tx pgx.Tx, userID, kind, eventID string, created time.Time) string {
	t.Helper()
	id, inserted, err := pg.InsertNotification(context.Background(), tx, Notification{
		EventID: eventID, UserID: userID, Kind: kind, Severity: "low",
		Title: "Title", Body: "Body.", DeliveryExpiresAt: time.Now().Add(time.Hour),
	})
	if err != nil || !inserted {
		t.Fatalf("insert %s: %v %v", eventID, inserted, err)
	}
	if _, err := tx.Exec(context.Background(), `UPDATE notifications SET created_at = $2 WHERE id = $1`, id, created.UTC()); err != nil {
		t.Fatal(err)
	}
	return id
}

func migrationUp(t *testing.T, name string) []string {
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
	for part := range strings.SplitSeq(up, ";") {
		stmt := strings.TrimSpace(part)
		if stmt == "" || commentOnly(stmt) {
			continue
		}
		statements = append(statements, stmt)
	}
	return statements
}

func commentOnly(stmt string) bool {
	for line := range strings.SplitSeq(stmt, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed != "" && !strings.HasPrefix(trimmed, "--") {
			return false
		}
	}
	return true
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
			notification_tombstones,
			pool_swaps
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

func TestDeclareKindsAdvancesEpochOnlyOnGrowth(t *testing.T) {
	pg, pool := openStore(t)
	ctx := t.Context()
	tx := begin(t, pool)
	if _, err := pg.Register(ctx, tx, RegisterInput{
		DeviceID: "phone", TokenHash: bytes32(7), UserID: "42", Wallet: "0xabc", AllowCreate: true,
	}); err != nil {
		t.Fatal(err)
	}
	v1 := []string{"offramp.completed", "voucher.received"}
	got, err := pg.DeclareKinds(ctx, tx, "phone", v1)
	if err != nil || got.Epoch != 0 || len(got.Kinds) != 2 {
		t.Fatalf("default = %+v, %v", got, err)
	}
	grown := []string{"message.received", "offramp.completed", "voucher.received"}
	got, err = pg.DeclareKinds(ctx, tx, "phone", grown)
	if err != nil || got.Epoch != 1 || len(got.Kinds) != 3 {
		t.Fatalf("grown = %+v, %v", got, err)
	}
	if got, err = pg.DeclareKinds(ctx, tx, "phone", grown); err != nil || got.Epoch != 1 {
		t.Fatalf("repeat = %+v, %v", got, err)
	}
	if got, err = pg.DeclareKinds(ctx, tx, "phone", v1); err != nil || got.Epoch != 1 || len(got.Kinds) != 2 {
		t.Fatalf("shrunk = %+v, %v", got, err)
	}
	if got, err = pg.DeclareKinds(ctx, tx, "phone", grown); err != nil || got.Epoch != 2 {
		t.Fatalf("regrown = %+v, %v", got, err)
	}
	if _, err := pg.DeclareKinds(ctx, tx, "missing", v1); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing device = %v", err)
	}
}

func TestKindGateFiltersInboxAndPush(t *testing.T) {
	pg, pool := openStore(t)
	ctx := t.Context()
	tx := begin(t, pool)
	for _, device := range []string{"old", "new"} {
		if _, err := pg.Register(ctx, tx, RegisterInput{
			DeviceID: device, TokenHash: bytes32(7), UserID: "42", Wallet: "0xabc", AllowCreate: true, MaxPerUser: 10,
			Subscription: &SubscriptionInput{Endpoint: "https://push.example/" + device, P256dh: "k", Auth: "a", VAPIDVersion: "v1"},
		}); err != nil {
			t.Fatal(err)
		}
	}
	all := []string{"helpdesk.reply", "message.accepted", "message.received", "message.request", "offramp.completed", "voucher.received"}
	if _, err := pg.DeclareKinds(ctx, tx, "new", all); err != nil {
		t.Fatal(err)
	}
	voucher := insertNote(t, pg, tx, "42", "voucher.received", "0xaaa:1", time.Unix(1_700_000_100, 0))
	message := insertNote(t, pg, tx, "42", "message.received", "messaging:1", time.Unix(1_700_000_200, 0))
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		kind    string
		devices []string
	}{
		{kind: "voucher.received", devices: []string{"new", "old"}},
		{kind: "message.received", devices: []string{"new"}},
	} {
		subs, err := pg.EligibleSubscriptions(ctx, pool, "42", tc.kind)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, sub := range subs {
			got = append(got, strings.TrimPrefix(sub.Endpoint, "https://push.example/"))
		}
		slices.Sort(got)
		if !slices.Equal(got, tc.devices) {
			t.Fatalf("%s targets = %v", tc.kind, got)
		}
	}
	head, err := pg.SyncHead(ctx, pool, "42")
	if err != nil {
		t.Fatal(err)
	}
	ids := func(kinds []string) []string {
		t.Helper()
		page, err := pg.InboxPage(ctx, pool, InboxQuery{UserID: "42", Watermark: head, Limit: 50, Kinds: kinds})
		if err != nil {
			t.Fatal(err)
		}
		if len(page.Deletions) != 0 || page.LastRevision != head {
			t.Fatalf("page = %+v", page)
		}
		var out []string
		for _, msg := range page.Messages {
			out = append(out, msg.NotificationID)
		}
		return out
	}
	if got := ids([]string{"offramp.completed", "voucher.received"}); !slices.Equal(got, []string{voucher}) {
		t.Fatalf("v1 inbox = %v", got)
	}
	if got := ids(all); !slices.Equal(got, []string{voucher, message}) {
		t.Fatalf("declared inbox = %v", got)
	}
}

func TestPushSendSuppressesUndeclaredKind(t *testing.T) {
	pg, pool := openStore(t)
	ctx := t.Context()
	tx := begin(t, pool)
	reg, err := pg.Register(ctx, tx, RegisterInput{
		DeviceID: "phone", TokenHash: bytes32(7), UserID: "42", Wallet: "0xabc", AllowCreate: true,
		Subscription: &SubscriptionInput{Endpoint: "https://push.example/phone", P256dh: "k", Auth: "a", VAPIDVersion: "v1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	subs, err := pg.EligibleSubscriptions(ctx, tx, "42", "voucher.received")
	if err != nil || len(subs) != 1 {
		t.Fatalf("subs = %v, %v", subs, err)
	}
	id := insertNote(t, pg, tx, "42", "message.received", "messaging:2", time.Now())
	deliveryID, _, err := pg.InsertDelivery(ctx, tx, id, reg.RegistrationID+":"+subs[0].SubscriptionID, reg.RegistrationID, time.Now().Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	send, err := pg.LoadPushSend(ctx, tx, deliveryID)
	if err != nil {
		t.Fatal(err)
	}
	if status, stop := send.StopStatus(time.Now()); send.KindDeclared || !stop || status != "suppressed" {
		t.Fatalf("undeclared = %v %s %v", send.KindDeclared, status, stop)
	}
	if _, err := pg.DeclareKinds(ctx, tx, "phone", []string{"message.received", "voucher.received"}); err != nil {
		t.Fatal(err)
	}
	send, err = pg.LoadPushSend(ctx, tx, deliveryID)
	if err != nil {
		t.Fatal(err)
	}
	if status, stop := send.StopStatus(time.Now()); !send.KindDeclared || stop {
		t.Fatalf("declared = %v %s %v", send.KindDeclared, status, stop)
	}
}
