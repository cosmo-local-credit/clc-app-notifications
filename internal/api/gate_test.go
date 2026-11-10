package api

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/cosmo-local-credit/clc-notifications/internal/authn"
	"github.com/cosmo-local-credit/clc-notifications/internal/store"
	"github.com/cosmo-local-credit/clc-notifications/internal/util"
	"github.com/golang-jwt/jwt/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/wafer-labs/cyclone"
)

type (
	gateFixture struct {
		server  *API
		pool    *pgxpool.Pool
		pg      *store.Store
		session string
	}

	syncResult struct {
		Messages []struct {
			NotificationID string `json:"notificationId"`
			Kind           string `json:"kind"`
			ConversationID string `json:"conversationId"`
		} `json:"messages"`
		NextSyncCursor string `json:"nextSyncCursor"`
		HasMore        bool   `json:"hasMore"`
		ResetRequired  bool   `json:"resetRequired"`
	}
)

const (
	gateDevice = "phone"
	gateWallet = "0x1111111111111111111111111111111111111111"
)

var (
	gateToken      = strings.Repeat("ab", 32)
	allClientKinds = []string{
		"voucher.received", "offramp.completed", "message.received",
		"message.request", "message.accepted", "helpdesk.reply",
	}
)

func TestCapabilityGate(t *testing.T) {
	fx := openGate(t)
	registration := fx.register(t, nil)
	fx.note(t, "voucher.received", "0xaaa:1")
	fx.note(t, "message.received", "messaging:1")

	// A v1 client sees only its kinds, and the cursor moves past the filtered row.
	page := fx.sync(t, registration, "", nil)
	if page.ResetRequired || len(page.Messages) != 1 || page.Messages[0].Kind != "voucher.received" {
		t.Fatalf("v1 page = %+v", page)
	}
	cursor := page.NextSyncCursor
	page = fx.sync(t, registration, cursor, nil)
	if page.ResetRequired || len(page.Messages) != 0 {
		t.Fatalf("v1 repeat = %+v", page)
	}

	// The upgraded build declares more kinds. Its next sync is a reset that refills the inbox.
	page = fx.sync(t, registration, page.NextSyncCursor, allClientKinds)
	if !page.ResetRequired || len(page.Messages) != 2 {
		t.Fatalf("grown page = %+v", page)
	}
	page = fx.sync(t, registration, page.NextSyncCursor, allClientKinds)
	if page.ResetRequired || len(page.Messages) != 0 {
		t.Fatalf("after reset = %+v", page)
	}

	// A lost reset response is answered with another reset: the old cursor still has the old epoch.
	page = fx.sync(t, registration, cursor, allClientKinds)
	if !page.ResetRequired || len(page.Messages) != 2 {
		t.Fatalf("replayed old cursor = %+v", page)
	}

	// A rollback to an old build declares nothing again, and stops getting message kinds.
	fx.note(t, "message.received", "messaging:2")
	page = fx.sync(t, registration, page.NextSyncCursor, nil)
	if page.ResetRequired || len(page.Messages) != 0 {
		t.Fatalf("rolled back = %+v", page)
	}
	var kinds []string
	if err := fx.pool.QueryRow(t.Context(), `SELECT kinds FROM notification_devices WHERE device_id = $1`, gateDevice).Scan(&kinds); err != nil {
		t.Fatal(err)
	}
	if strings.Join(kinds, ",") != "offramp.completed,voucher.received" {
		t.Fatalf("stored kinds = %v", kinds)
	}
}

func TestRegisterAndRefreshDeclareKinds(t *testing.T) {
	fx := openGate(t)
	registration := fx.register(t, nil)
	page := fx.sync(t, registration, "", nil)
	cursor := page.NextSyncCursor

	fx.register(t, allClientKinds)
	if got := fx.epoch(t); got != 1 {
		t.Fatalf("epoch after register = %d", got)
	}
	page = fx.sync(t, registration, cursor, allClientKinds)
	if !page.ResetRequired {
		t.Fatalf("sync after register growth = %+v", page)
	}

	// The worker refreshes its subscription with the same set; nothing grows.
	rec := fx.post(t, "devices/refresh-subscription", map[string]any{
		"deviceId": gateDevice, "registrationId": registration,
		"pushSubscription": subscriptionJSON(), "kinds": allClientKinds,
	})
	if rec.Code != http.StatusOK || fx.epoch(t) != 1 {
		t.Fatalf("refresh = %d %s epoch=%d", rec.Code, rec.Body.String(), fx.epoch(t))
	}
	rec = fx.post(t, "devices/refresh-subscription", map[string]any{
		"deviceId": gateDevice, "registrationId": registration,
		"pushSubscription": subscriptionJSON(), "kinds": []string{"Not A Kind"},
	})
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid kinds = %d %s", rec.Code, rec.Body.String())
	}
}

func openGate(t *testing.T) gateFixture {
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
	_, file, _, _ := runtime.Caller(0)
	if err := store.Migrate(ctx, pool, filepath.Join(filepath.Dir(file), "..", "..", "migrations")); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		TRUNCATE TABLE notification_changes, notification_sync_heads, notification_receipts,
			notification_deliveries, notification_push_subscriptions, notification_device_links,
			notification_devices, notifications, notification_tombstones
		RESTART IDENTITY CASCADE`); err != nil {
		t.Fatal(err)
	}
	queries, err := store.LoadQueries()
	if err != nil {
		t.Fatal(err)
	}
	pg := store.New(queries)
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := x509.MarshalPKIXPublicKey(public)
	if err != nil {
		t.Fatal(err)
	}
	server, err := New(slog.New(slog.DiscardHandler), pool, pg, testDirectory{}, nil, util.Config{
		API:     util.APIConfig{PublicKey: string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: raw})), Environment: "test"},
		Push:    util.PushConfig{Version: "v1", PublicKey: "public", PrivateKey: "private"},
		Inbox:   util.InboxConfig{PageSize: 50, CursorTTL: time.Hour, FeedVersion: 1},
		Devices: util.DevicesConfig{MaxPerUser: 10, EnrollPerMinute: 100},
		Cursor:  util.CursorConfig{Secret: strings.Repeat("s", 32)},
	})
	if err != nil {
		t.Fatal(err)
	}
	session, err := jwt.NewWithClaims(jwt.SigningMethodEdDSA, jwt.MapClaims{
		"userId": 42, "ethereumAddress": gateWallet, "exp": time.Now().Add(time.Hour).Unix(),
	}).SignedString(private)
	if err != nil {
		t.Fatal(err)
	}
	return gateFixture{server: server, pool: pool, pg: pg, session: session}
}

func (fx gateFixture) post(t *testing.T, path string, body any) *httptest.ResponseRecorder {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/api/notifications/"+path, strings.NewReader(string(raw)))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(authn.DeviceTokenHeader, gateToken)
	req.AddCookie(&http.Cookie{Name: authn.CookieName, Value: fx.session})
	rec := httptest.NewRecorder()
	fx.server.Handler().ServeHTTP(rec, req)
	return rec
}

func (fx gateFixture) register(t *testing.T, kinds []string) string {
	t.Helper()
	body := map[string]any{"deviceId": gateDevice, "currentWalletAddress": gateWallet}
	if kinds != nil {
		body["kinds"] = kinds
	}
	rec := fx.post(t, "devices/register", body)
	if rec.Code != http.StatusOK {
		t.Fatalf("register = %d %s", rec.Code, rec.Body.String())
	}
	var out struct {
		RegistrationID string `json:"registrationId"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil || out.RegistrationID == "" {
		t.Fatalf("register body = %s, %v", rec.Body.String(), err)
	}
	return out.RegistrationID
}

func (fx gateFixture) sync(t *testing.T, registration, cursor string, kinds []string) syncResult {
	t.Helper()
	body := map[string]any{"deviceId": gateDevice, "registrationId": registration, "lastSyncCursor": cursor}
	if kinds != nil {
		body["kinds"] = kinds
	}
	rec := fx.post(t, "inbox/sync", body)
	if rec.Code != http.StatusOK {
		t.Fatalf("sync = %d %s", rec.Code, rec.Body.String())
	}
	var out syncResult
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func (fx gateFixture) note(t *testing.T, kind, eventID string) {
	t.Helper()
	tx, err := fx.pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, _, err := fx.pg.InsertNotification(t.Context(), tx, store.Notification{
		EventID: eventID, UserID: "42", Kind: kind, Severity: "medium",
		Title: "Title", Body: "Body.", DeliveryExpiresAt: time.Now().Add(time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func (fx gateFixture) epoch(t *testing.T) int64 {
	t.Helper()
	var epoch int64
	if err := fx.pool.QueryRow(t.Context(), `SELECT kinds_epoch FROM notification_devices WHERE device_id = $1`, gateDevice).Scan(&epoch); err != nil {
		t.Fatal(err)
	}
	return epoch
}

func subscriptionJSON() map[string]any {
	return map[string]any{
		"endpoint": "https://fcm.googleapis.com/fcm/send/phone",
		"keys": map[string]string{
			"p256dh": base64.RawURLEncoding.EncodeToString(append([]byte{4}, make([]byte, 64)...)),
			"auth":   base64.RawURLEncoding.EncodeToString(make([]byte, 16)),
		},
	}
}
