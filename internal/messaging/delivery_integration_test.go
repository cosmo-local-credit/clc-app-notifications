//go:build integration

package messaging

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cosmo-local-credit/clc-notifications/internal/authn"
	"github.com/cosmo-local-credit/clc-notifications/internal/core"
	"github.com/cosmo-local-credit/clc-notifications/internal/policy"
	"github.com/cosmo-local-credit/clc-notifications/internal/push"
	"github.com/cosmo-local-credit/clc-notifications/internal/store"
	"github.com/cosmo-local-credit/clc-notifications/internal/util"
	"github.com/cosmo-local-credit/clc-notifications/internal/wire"
	"github.com/cosmo-local-credit/clc-notifications/internal/worker"
	"github.com/wafer-labs/cyclone"
	"github.com/wafer-labs/cyclone/cyclonetest"
)

type (
	absentRealtime struct {
		published *int
		mu        *sync.Mutex
	}

	recordingPush struct {
		mu        sync.Mutex
		endpoints []string
		payloads  []wire.Payload
	}

	coreDirectory struct {
		users map[string]core.User
	}
)

func TestMain(m *testing.M) {
	if os.Getenv("CYCLONETEST_DSN") == "" && os.Getenv("NOTIFICATIONS_TEST_DSN") != "" {
		if err := os.Setenv("CYCLONETEST_DSN", os.Getenv("NOTIFICATIONS_TEST_DSN")); err != nil {
			panic(err)
		}
	}
	os.Exit(m.Run())
}

// A messaging event reaches Web Push only on installations that declared its
// kind, and a stale event reaches neither realtime nor push.
func TestMessagingPushHonorsGateAndStaleness(t *testing.T) {
	env := cyclonetest.New(t, cyclonetest.WithAutoStart(false), cyclonetest.WithMaxConns(32),
		cyclonetest.WithWorkers(1), cyclonetest.WithTxSlots(1))
	ctx := context.Background()
	pg := goodStore(t)
	wallet, err := authn.CanonicalAddress(addrBob)
	if err != nil {
		t.Fatal(err)
	}
	users := map[string]core.User{
		"1": {ID: "1", Address: strings.ToLower(addrAlice), Status: "APPROVED"},
		"2": {ID: "2", Address: wallet, Status: "APPROVED"},
	}
	published, mu := 0, &sync.Mutex{}
	sender := &recordingPush{}
	service := worker.New(worker.Opts{
		Logger: slog.New(slog.DiscardHandler), Store: pg,
		Realtime: absentRealtime{published: &published, mu: mu}, Push: sender,
		Directory: coreDirectory{users: users},
	})
	if err := service.Bootstrap(ctx, env.Pool(), worker.BootstrapOpts{
		Migrations: migrationsDir(t), Handlers: true, TxSlots: 2, RealtimeWorkers: 1,
		PushWorkers: 1, MaxReclaims: 3, Retention: time.Hour,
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
	for _, device := range []string{"v1", "messaging"} {
		if _, err := pg.Register(ctx, tx, store.RegisterInput{
			DeviceID: device, TokenHash: make([]byte, 32), UserID: "2", Wallet: wallet,
			AllowCreate: true, MaxPerUser: 10,
			Subscription: &store.SubscriptionInput{
				Endpoint: "https://push.example/" + device, P256dh: "key", Auth: "auth", VAPIDVersion: "v1",
			},
		}); err != nil {
			t.Fatal(err)
		}
	}
	declared, err := policy.DeclaredKinds([]string{"voucher.received", "offramp.completed", "message.received"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pg.DeclareKinds(ctx, tx, "messaging", declared); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC().Truncate(time.Second)
	intake := New(Opts{
		Logger: slog.New(slog.DiscardHandler), Pool: env.Pool(), Store: pg,
		Directory: &memoryDirectory{users: users, names: map[string]string{"1": "amina"}},
		Worker:    service, Realtime: &recordingPublisher{},
		Rules: policy.New(util.PolicyConfig{
			ClockSkew: time.Minute,
			Messaging: util.KindPolicy{DisplayWait: time.Second, AlertLifetime: time.Hour},
		}),
	}, Config{ResolveNak: time.Second, DBNak: time.Second, StaleAfter: 10 * time.Minute})

	deliver := func(eventID string, occurred time.Time) {
		t.Helper()
		raw := strings.Replace(body("message.created", "direct", 42, 1, member(2, addrBob, true), occurred), testEventID, eventID, 1)
		if out := intake.process(ctx, "MESSAGING.message.created", []byte(raw)); out.settle != settleAck {
			t.Fatalf("outcome = %+v", out)
		}
		var runID string
		if err := env.Pool().QueryRow(ctx, `SELECT run_id FROM notifications WHERE event_id = $1`, "messaging:"+eventID).Scan(&runID); err != nil {
			t.Fatal(err)
		}
		if status := env.RunUntilComplete(cyclone.RunID(runID)); status.State != cyclone.RunCompleted {
			t.Fatalf("fanout = %+v", status)
		}
		rows, err := env.Pool().Query(ctx, `
			SELECT d.run_id FROM notification_deliveries d
			JOIN notifications n ON n.id = d.notification_id
			WHERE n.event_id = $1`, "messaging:"+eventID)
		if err != nil {
			t.Fatal(err)
		}
		var runs []string
		for rows.Next() {
			var run string
			if err := rows.Scan(&run); err != nil {
				t.Fatal(err)
			}
			runs = append(runs, run)
		}
		rows.Close()
		for _, run := range runs {
			env.RunUntilComplete(cyclone.RunID(run))
		}
	}

	deliver("11111111-1111-4111-8111-111111111111", now)
	var targets []string
	if err := env.Pool().QueryRow(ctx, `
		SELECT array_agg(l.device_id ORDER BY l.device_id) FROM notification_deliveries d
		JOIN notification_device_links l ON l.id = d.device_link_id`).Scan(&targets); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(targets, []string{"messaging"}) {
		t.Fatalf("delivery rows = %v", targets)
	}
	if got := sender.sent(); !slices.Equal(got, []string{"https://push.example/messaging"}) {
		t.Fatalf("push targets = %v", got)
	}
	payload := sender.last()
	if payload.Kind != "message.received" || payload.Body != "amina sent you a message." ||
		payload.TargetURL != "/messages/42" || payload.ConversationID != "42" || payload.WalletAddressTarget != wallet {
		t.Fatalf("push payload = %+v", payload)
	}

	deliver("22222222-2222-4222-8222-222222222222", now.Add(-11*time.Minute))
	if got := sender.sent(); len(got) != 1 {
		t.Fatalf("stale event pushed: %v", got)
	}
	mu.Lock()
	defer mu.Unlock()
	if published != 0 {
		t.Fatalf("realtime publications = %d", published)
	}
}

func (r absentRealtime) Subscribers(context.Context, string) (int, error) { return 0, nil }

func (r absentRealtime) Publish(context.Context, string, []byte) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	*r.published++
	return nil
}

func (p *recordingPush) Send(_ context.Context, req push.Request) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	var payload wire.Payload
	if err := json.Unmarshal(req.Payload, &payload); err != nil {
		return "", err
	}
	p.endpoints = append(p.endpoints, req.Subscription.Endpoint)
	p.payloads = append(p.payloads, payload)
	return "accepted", nil
}

func (p *recordingPush) sent() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.endpoints)
}

func (p *recordingPush) last() wire.Payload {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.payloads) == 0 {
		return wire.Payload{}
	}
	return p.payloads[len(p.payloads)-1]
}

func (d coreDirectory) ApprovedByID(_ context.Context, userID string) (core.User, error) {
	user, ok := d.users[userID]
	if !ok {
		return core.User{}, core.ErrNotFound
	}
	return user, nil
}

func (d coreDirectory) ApprovedByAddress(context.Context, string) (core.User, error) {
	return core.User{}, core.ErrNotFound
}

func (coreDirectory) Token(context.Context, int, string) (core.Token, error) {
	return core.Token{}, nil
}

func (coreDirectory) Pool(context.Context, int, string) (core.Pool, error) {
	return core.Pool{}, nil
}
