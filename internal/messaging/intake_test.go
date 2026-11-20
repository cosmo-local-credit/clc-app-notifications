package messaging

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cosmo-local-credit/clc-notifications/internal/authn"
	"github.com/cosmo-local-credit/clc-notifications/internal/core"
	"github.com/cosmo-local-credit/clc-notifications/internal/policy"
	"github.com/cosmo-local-credit/clc-notifications/internal/store"
	"github.com/cosmo-local-credit/clc-notifications/internal/util"
	"github.com/cosmo-local-credit/clc-notifications/internal/wire"
	"github.com/cosmo-local-credit/clc-notifications/internal/worker"
	"github.com/jackc/pgx/v5/pgxpool"
)

type (
	memoryDirectory struct {
		users map[string]core.User
		names map[string]string
		down  bool
	}

	recordingPublisher struct {
		mu    sync.Mutex
		sent  map[string][]string
		fail  bool
		calls int
	}

	intakeFixture struct {
		intake *Intake
		pool   *pgxpool.Pool
		dir    *memoryDirectory
		pub    *recordingPublisher
	}

	storedNote struct {
		EventID, UserID, Kind, Title, Body string
		Data                               wire.EventData
		Expires                            time.Time
	}
)

func TestIntakeStoresAlertsAndSyncsOthers(t *testing.T) {
	fx := openIntake(t)
	raw := body("message.created", "direct", 123, 1, member(2, addrBob, true)+","+member(1, addrAlice, false), testNow)
	if out := fx.intake.process(t.Context(), "MESSAGING.message.created", []byte(raw)); out.settle != settleAck {
		t.Fatalf("outcome = %+v", out)
	}
	notes := fx.notes(t)
	if len(notes) != 1 {
		t.Fatalf("notes = %+v", notes)
	}
	note := notes[0]
	if note.EventID != "messaging:"+testEventID || note.UserID != "2" || note.Kind != "message.received" ||
		note.Title != "New message" || note.Body != "amina sent you a message." {
		t.Fatalf("note = %+v", note)
	}
	wallet, err := authn.CanonicalAddress(addrBob)
	if err != nil {
		t.Fatal(err)
	}
	if note.Data.TargetURL != "/messages/123" || note.Data.ConversationID != "123" || note.Data.WalletAddressTarget != wallet {
		t.Fatalf("data = %+v", note.Data)
	}
	if !note.Expires.Equal(testNow.Add(time.Hour)) {
		t.Fatalf("expires = %s", note.Expires)
	}
	if got := fx.pub.messages("1"); len(got) != 1 || got[0] != `{"type":"messaging","conversationId":123}` {
		t.Fatalf("sync = %v", got)
	}
	if got := fx.pub.messages("2"); len(got) != 0 {
		t.Fatalf("alerted member got a sync publication: %v", got)
	}
	var runs int
	if err := fx.pool.QueryRow(t.Context(), `SELECT count(*) FROM river_job WHERE kind = 'notification.in_app'`).Scan(&runs); err != nil {
		t.Fatal(err)
	}
	if runs != 1 {
		t.Fatalf("fanout runs = %d", runs)
	}

	// A redelivery after the JetStream window stores nothing new and submits no run.
	if out := fx.intake.process(t.Context(), "MESSAGING.message.created", []byte(raw)); out.settle != settleAck {
		t.Fatalf("replay outcome = %+v", out)
	}
	if n := len(fx.notes(t)); n != 1 {
		t.Fatalf("replay notes = %d", n)
	}
	if err := fx.pool.QueryRow(t.Context(), `SELECT count(*) FROM river_job WHERE kind = 'notification.in_app'`).Scan(&runs); err != nil {
		t.Fatal(err)
	}
	if runs != 1 {
		t.Fatalf("replay fanout runs = %d", runs)
	}

	// The next message is a new event and alerts again.
	next := strings.Replace(raw, testEventID, "1a2b3c4d-0000-4000-8000-000000000002", 1)
	if out := fx.intake.process(t.Context(), "MESSAGING.message.created", []byte(next)); out.settle != settleAck {
		t.Fatalf("next outcome = %+v", out)
	}
	if n := len(fx.notes(t)); n != 2 {
		t.Fatalf("second message notes = %d", n)
	}
}

func TestIntakeStoresPoolVoucherAdmission(t *testing.T) {
	fx := openIntake(t)
	conversationID := int64(0)
	push := true
	raw, err := json.Marshal(Event{
		EventID: testEventID, Kind: eventPoolVoucherAdmitted,
		OccurredAt: testNow.Format(time.RFC3339), ConversationID: &conversationID,
		Audience: []Member{{UserID: 2, Address: addrBob, Push: &push}},
		Resource: &Resource{
			Kind: "pool", Address: addrAlice, Name: "Community Pool",
			VoucherAddress: addrAdmin, VoucherName: "Local Voucher",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if out := fx.intake.process(t.Context(), SubjectPrefix+eventPoolVoucherAdmitted, raw); out.settle != settleAck {
		t.Fatalf("outcome = %+v", out)
	}
	notes := fx.notes(t)
	if len(notes) != 1 {
		t.Fatalf("notes = %+v", notes)
	}
	note := notes[0]
	if note.Kind != "pool.voucher_admitted" || note.Title != "Voucher added to Pool" ||
		note.Body != "Local Voucher was approved in Community Pool." ||
		note.Data.TargetURL != "/pools/"+addrAlice || note.Data.ConversationID != "" {
		t.Fatalf("note = %+v", note)
	}
}

func TestIntakeStoresSafeApprovalContext(t *testing.T) {
	fx := openIntake(t)
	conversationID := int64(0)
	push := true
	safeTxHash := "0x" + strings.Repeat("a", 64)
	raw, err := json.Marshal(Event{
		EventID: testEventID, Kind: eventSafeApproved,
		OccurredAt: testNow.Format(time.RFC3339), ConversationID: &conversationID,
		Actor:    &Party{UserID: 1, Address: addrAlice},
		Audience: []Member{{UserID: 1, Address: addrAlice, Push: &push}, {UserID: 2, Address: addrBob, Push: &push}},
		Resources: []Resource{{
			Kind: "pool", Address: addrAdmin, Name: "Community Pool",
			VoucherAddress: addrBob, VoucherName: "Local Voucher",
		}},
		SafeApproval: &SafeApproval{
			SafeAddress: addrAdmin, SafeTxHash: safeTxHash, Stage: eventSafeApproved,
			Approvals: 2, ApprovalsRequired: 2, TransactionKind: "action", Action: "approve_voucher",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if out := fx.intake.process(t.Context(), SubjectPrefix+eventSafeApproved, raw); out.settle != settleAck {
		t.Fatalf("outcome = %+v", out)
	}
	notes := fx.notes(t)
	if len(notes) != 2 {
		t.Fatalf("notes = %+v", notes)
	}
	for _, note := range notes {
		if note.Kind != eventSafeApproved || note.Title != "Safe action approved" ||
			note.Body != "amina approved adding Local Voucher to Community Pool (2/2 signers)." ||
			note.Data.SafeAddress != addrAdmin || note.Data.SafeTxHash != safeTxHash ||
			note.Data.ActorAddress != addrAlice || note.Data.ActorUsername != "amina" ||
			note.Data.Approvals != 2 || note.Data.ApprovalsRequired != 2 ||
			note.Data.SafeAction != "approve_voucher" || note.Data.TransactionKind != "action" ||
			len(note.Data.Resources) != 1 || note.Data.Resources[0].Name != "Community Pool" ||
			note.Data.Resources[0].VoucherName != "Local Voucher" {
			t.Fatalf("note = %+v", note)
		}
	}
}

func TestSafeApprovalRejectionCopy(t *testing.T) {
	resources := []Resource{{
		Kind: "pool", Address: addrAdmin, Name: "Community Pool",
		VoucherAddress: addrBob, VoucherName: "Local Voucher",
	}}
	approval := &SafeApproval{Approvals: 1, ApprovalsRequired: 2, Action: "approve_voucher"}
	for _, test := range []struct {
		kind, title, body string
	}{
		{eventSafeRejectionProposed, "Safe rejection proposed", "amina proposed a rejection for adding Local Voucher to Community Pool (1/2 signers)."},
		{eventSafeRejectionConfirmed, "Safe rejection signed", "amina signed the rejection for adding Local Voucher to Community Pool (1/2 signers)."},
		{eventSafeRejectionApproved, "Safe rejection approved", "amina approved the rejection for adding Local Voucher to Community Pool (1/2 signers)."},
	} {
		title, body := safeApprovalCopy(test.kind, "amina", resources, approval)
		if title != test.title || body != test.body {
			t.Fatalf("%s = %q, %q", test.kind, title, body)
		}
	}
}

func TestIntakeCopyNamesSenderOrSupport(t *testing.T) {
	fx := openIntake(t)
	cases := []struct {
		kind, conversation string
		actor              int64
		audience           string
		wantKind, wantBody string
	}{
		{"conversation.requested", "direct", 1, member(2, addrBob, true), "message.request", "amina wants to message you."},
		{"conversation.accepted", "direct", 2, member(1, addrAlice, true), "message.accepted", "Someone accepted your message request."},
		{"message.created", "helpdesk", 9, member(1, addrAlice, true), "helpdesk.reply", "Support sent you a message."},
	}
	for n, tc := range cases {
		raw := strings.Replace(body(tc.kind, tc.conversation, 77, tc.actor, tc.audience, testNow),
			testEventID, "00000000-0000-4000-8000-00000000000"+string(rune('1'+n)), 1)
		if out := fx.intake.process(t.Context(), SubjectPrefix+tc.kind, []byte(raw)); out.settle != settleAck {
			t.Fatalf("%s outcome = %+v", tc.kind, out)
		}
	}
	got := map[string]string{}
	for _, note := range fx.notes(t) {
		got[note.Kind] = note.Body
		if strings.Contains(note.Body, "hello") {
			t.Fatalf("body leaked text: %s", note.Body)
		}
	}
	for _, tc := range cases {
		if got[tc.wantKind] != tc.wantBody {
			t.Fatalf("%s body = %q", tc.wantKind, got[tc.wantKind])
		}
	}
}

func TestIntakeStaleEventStoresWithoutAlert(t *testing.T) {
	fx := openIntake(t)
	occurred := testNow.Add(-11 * time.Minute)
	raw := body("message.created", "direct", 5, 1, member(2, addrBob, true), occurred)
	if out := fx.intake.process(t.Context(), "MESSAGING.message.created", []byte(raw)); out.settle != settleAck {
		t.Fatalf("outcome = %+v", out)
	}
	notes := fx.notes(t)
	if len(notes) != 1 || notes[0].Expires.After(testNow) {
		t.Fatalf("stale notes = %+v", notes)
	}
}

func TestIntakeSettlement(t *testing.T) {
	fx := openIntake(t)
	raw := body("message.created", "direct", 5, 1, member(2, addrBob, true)+","+member(1, addrAlice, false), testNow)

	if out := fx.intake.process(t.Context(), "MESSAGING.message.created", []byte(`{"eventId":`)); out.settle != settleTerm {
		t.Fatalf("malformed = %+v", out)
	}
	if out := fx.intake.process(t.Context(), "MESSAGING.conversation.read", []byte(raw)); out.settle != settleTerm {
		t.Fatalf("wrong subject = %+v", out)
	}

	fx.dir.down = true
	if out := fx.intake.process(t.Context(), "MESSAGING.message.created", []byte(raw)); out.settle != settleNak || out.delay != time.Second {
		t.Fatalf("lookup down = %+v", out)
	}
	if n := len(fx.notes(t)); n != 0 || len(fx.pub.messages("1")) != 0 {
		t.Fatalf("lookup failure stored %d notes or synced", n)
	}
	fx.dir.down = false

	// A failed commit is retried, and no sync goes out before it commits.
	if _, err := fx.pool.Exec(t.Context(), `ALTER TABLE river_job ADD CONSTRAINT reject_in_app CHECK (kind <> 'notification.in_app')`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := fx.pool.Exec(context.Background(), `ALTER TABLE river_job DROP CONSTRAINT IF EXISTS reject_in_app`); err != nil {
			t.Error(err)
		}
	})
	if out := fx.intake.process(t.Context(), "MESSAGING.message.created", []byte(raw)); out.settle != settleNak || out.delay != 2*time.Second {
		t.Fatalf("commit failure = %+v", out)
	}
	if len(fx.pub.messages("1")) != 0 {
		t.Fatal("synced before commit")
	}
	if n := len(fx.notes(t)); n != 0 {
		t.Fatalf("enqueue failure stored %d notes", n)
	}
	if _, err := fx.pool.Exec(t.Context(), "ALTER TABLE river_job DROP CONSTRAINT reject_in_app"); err != nil {
		t.Fatal(err)
	}

	// A lost sync publication costs only latency; the event is still acked.
	fx.pub.fail = true
	if out := fx.intake.process(t.Context(), "MESSAGING.message.created", []byte(raw)); out.settle != settleAck {
		t.Fatalf("realtime down = %+v", out)
	}
	if n := len(fx.notes(t)); n != 1 {
		t.Fatalf("notes = %d", n)
	}

	// A member who is no longer approved gets nothing; the event is still acked.
	delete(fx.dir.users, "2")
	other := strings.Replace(raw, testEventID, "00000000-0000-4000-8000-0000000000ff", 1)
	if out := fx.intake.process(t.Context(), "MESSAGING.message.created", []byte(other)); out.settle != settleAck {
		t.Fatalf("unapproved = %+v", out)
	}
	if n := len(fx.notes(t)); n != 1 {
		t.Fatalf("unapproved stored a note: %d", n)
	}
}

func TestIntakeBlockWithoutConversationSyncs(t *testing.T) {
	fx := openIntake(t)
	raw := body("block.changed", "", 0, 1, member(1, addrAlice, false), testNow)
	if out := fx.intake.process(t.Context(), "MESSAGING.block.changed", []byte(raw)); out.settle != settleAck {
		t.Fatalf("outcome = %+v", out)
	}
	if got := fx.pub.messages("1"); len(got) != 1 || got[0] != `{"type":"messaging","conversationId":0}` {
		t.Fatalf("sync = %v", got)
	}
	if n := len(fx.notes(t)); n != 0 {
		t.Fatalf("notes = %d", n)
	}
}

func (d *memoryDirectory) ApprovedByID(_ context.Context, userID string) (core.User, error) {
	if d.down {
		return core.User{}, core.ErrUnavailable
	}
	user, ok := d.users[userID]
	if !ok {
		return core.User{}, core.ErrNotFound
	}
	return user, nil
}

func (d *memoryDirectory) Username(_ context.Context, userID string) (string, error) {
	if d.down {
		return "", core.ErrUnavailable
	}
	return d.names[userID], nil
}

func (p *recordingPublisher) Publish(_ context.Context, userID string, payload []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls++
	if p.fail {
		return errors.New("centrifugo unavailable")
	}
	if p.sent == nil {
		p.sent = map[string][]string{}
	}
	p.sent[userID] = append(p.sent[userID], string(payload))
	return nil
}

func (p *recordingPublisher) messages(userID string) []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.sent[userID]
}

func openIntake(t *testing.T) intakeFixture {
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
	pg := goodStore(t)
	dir := &memoryDirectory{
		users: map[string]core.User{
			"1": {ID: "1", Address: strings.ToLower(addrAlice), Status: "APPROVED"},
			"2": {ID: "2", Address: strings.ToLower(addrBob), Status: "APPROVED"},
		},
		names: map[string]string{"1": "amina"},
	}
	workers := worker.New(worker.Opts{Logger: slog.New(slog.DiscardHandler), Store: pg})
	if err := workers.Bootstrap(ctx, pool, worker.BootstrapOpts{Migrations: migrationsDir(t)}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := workers.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	if _, err := pool.Exec(ctx, `
		TRUNCATE TABLE notification_changes, notification_sync_heads, notification_receipts,
			notification_deliveries, notification_push_subscriptions, notification_device_links,
			notification_devices, notifications, notification_tombstones
		RESTART IDENTITY CASCADE`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `TRUNCATE river_job RESTART IDENTITY CASCADE`); err != nil {
		t.Fatal(err)
	}
	pub := &recordingPublisher{}
	rules := policy.New(util.PolicyConfig{
		ClockSkew: time.Minute,
		Messaging: util.KindPolicy{DisplayWait: 10 * time.Second, AlertLifetime: time.Hour},
	})
	intake := New(Opts{
		Logger: slog.New(slog.DiscardHandler), Pool: pool, Store: pg, Directory: dir,
		Worker: workers, Realtime: pub, Rules: rules,
	}, Config{ResolveNak: time.Second, DBNak: 2 * time.Second, StaleAfter: 10 * time.Minute})
	intake.now = func() time.Time { return testNow }
	return intakeFixture{intake: intake, pool: pool, dir: dir, pub: pub}
}

func (fx intakeFixture) notes(t *testing.T) []storedNote {
	t.Helper()
	rows, err := fx.pool.Query(t.Context(), `
		SELECT event_id, user_id, kind, title, body, data, delivery_expires_at
		FROM notifications ORDER BY created_at, id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []storedNote
	for rows.Next() {
		var note storedNote
		var raw json.RawMessage
		if err := rows.Scan(&note.EventID, &note.UserID, &note.Kind, &note.Title, &note.Body, &raw, &note.Expires); err != nil {
			t.Fatal(err)
		}
		note.Data = wire.DecodeEventData(raw)
		out = append(out, note)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func goodStore(t *testing.T) *store.Store {
	t.Helper()
	queries, err := store.LoadQueries()
	if err != nil {
		t.Fatal(err)
	}
	return store.New(queries)
}

func migrationsDir(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("caller")
	}
	return filepath.Join(filepath.Dir(file), "..", "..", "migrations")
}
