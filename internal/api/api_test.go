package api

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/cosmo-local-credit/clc-notifications/internal/authn"
	"github.com/cosmo-local-credit/clc-notifications/internal/core"
	"github.com/cosmo-local-credit/clc-notifications/internal/store"
	"github.com/cosmo-local-credit/clc-notifications/internal/util"
	"github.com/cosmo-local-credit/clc-notifications/pkg/api"
	"github.com/golang-jwt/jwt/v5"
)

type (
	testDirectory struct{}
)

func TestHealthAndMissingSession(t *testing.T) {
	server, _ := testAPI(t)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	server.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("health = %d %s", rec.Code, rec.Body.String())
	}
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/api/notifications/devices/register", nil)
	server.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("register = %d %s", rec.Code, rec.Body.String())
	}
	var body api.ErrResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.Ok || body.ErrCode != api.ErrJWTAuth || body.Error == "" {
		t.Fatalf("body = %+v", body)
	}
}

func TestProofOperationsRequireCapturedRegistration(t *testing.T) {
	server, _ := testAPI(t)
	for _, path := range []string{"devices/unlink-wallet", "devices/disable", "devices/refresh-subscription", "acks/delivery", "acks/click"} {
		t.Run(path, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/api/notifications/"+path,
				strings.NewReader(`{"deviceId":"phone","notificationId":"11111111-1111-4111-8111-111111111111"}`))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set(authn.DeviceTokenHeader, strings.Repeat("11", 32))
			rec := httptest.NewRecorder()
			server.Handler().ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("missing registration = %d %s", rec.Code, rec.Body.String())
			}
		})
	}
}

func TestRealtimeTokenIdentifiesOwnerAndPublicEndpoint(t *testing.T) {
	server, private := testAPI(t)
	token, err := jwt.NewWithClaims(jwt.SigningMethodEdDSA, jwt.MapClaims{
		"userId": 42, "ethereumAddress": "0x1111111111111111111111111111111111111111",
		"iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix(),
	}).SignedString(private)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/api/notifications/realtime/token", nil)
	req.AddCookie(&http.Cookie{Name: authn.CookieName, Value: token})
	rec := httptest.NewRecorder()
	server.Handler().ServeHTTP(rec, req)
	var response struct {
		Token         string `json:"token"`
		UserID        string `json:"userId"`
		WalletAddress string `json:"walletAddress"`
		WebsocketURL  string `json:"websocketUrl"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if rec.Code != http.StatusOK || response.UserID != "42" || response.Token == "" ||
		response.WalletAddress != "0x1111111111111111111111111111111111111111" ||
		response.WebsocketURL != "wss://realtime.example/connection/websocket" || rec.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("realtime token = %d %+v", rec.Code, response)
	}
}

func testAPI(t *testing.T) (*API, ed25519.PrivateKey) {
	t.Helper()
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := x509.MarshalPKIXPublicKey(public)
	if err != nil {
		t.Fatal(err)
	}
	block := pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: raw})
	server, err := New(slog.New(slog.DiscardHandler), nil, nil, testDirectory{}, util.Config{
		API: util.APIConfig{PublicKey: string(block)},
		Centrifugo: util.CentrifugoConfig{
			HMACSecret: "test-realtime-secret", Audience: "notifications", TokenTTL: time.Hour,
			WebsocketURL: "wss://realtime.example/connection/websocket",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return server, private
}

func (testDirectory) ApprovedByID(_ context.Context, userID string) (core.User, error) {
	return core.User{ID: userID, Address: "0x1111111111111111111111111111111111111111", Status: "APPROVED"}, nil
}

func (testDirectory) ApprovedByAddress(context.Context, string) (core.User, error) {
	return core.User{}, core.ErrNotFound
}

func (testDirectory) Token(context.Context, int, string) (core.Token, error) {
	return core.Token{}, nil
}

func (testDirectory) Pool(context.Context, int, string) (core.Pool, error) {
	return core.Pool{}, nil
}

func TestMapProofError(t *testing.T) {
	err := mapErr(store.ErrProof)
	var failure *httpError
	if !errors.As(err, &failure) || failure.StatusCode() != http.StatusUnauthorized || failure.code != api.ErrCodeProofRejected {
		t.Fatalf("mapped = %v", err)
	}
}
