package authn

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

func TestCanonicalAddress(t *testing.T) {
	const lower = "0x5aaeb6053f3e94c9b9a09f33669435e7ef1beaed"
	const want = "0x5aAeb6053F3E94C9b9A09f33669435E7Ef1BeAed"
	got, err := CanonicalAddress(lower)
	if err != nil || got != want {
		t.Fatalf("canonical = %s, %v", got, err)
	}
	if !SameAddress("0X"+lower[2:], want) {
		t.Fatal("same address")
	}
	if SameAddress("0x1234", want) {
		t.Fatal("short address matched")
	}
	if !IsZeroAddress("0x0000000000000000000000000000000000000000") {
		t.Fatal("zero address")
	}
	if IsZeroAddress(want) {
		t.Fatal("non-zero address")
	}
}

func TestHashDeviceToken(t *testing.T) {
	hexToken := "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"
	sum, err := HashDeviceToken(hexToken)
	if err != nil || len(sum) != 32 {
		t.Fatalf("hex hash len=%d err=%v", len(sum), err)
	}
	raw, err := hex.DecodeString(hexToken)
	if err != nil {
		t.Fatal(err)
	}
	again, err := HashDeviceToken(base64.RawURLEncoding.EncodeToString(raw))
	if err != nil {
		t.Fatal(err)
	}
	if string(sum) != string(again) {
		t.Fatal("hex and base64 hashes differ")
	}
	if _, err := HashDeviceToken("short"); err == nil {
		t.Fatal("short token")
	}
}

func TestParseSession(t *testing.T) {
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 10, 17, 12, 0, 0, 0, time.UTC)
	sign := func(claims userClaims) string {
		t.Helper()
		token := jwt.NewWithClaims(jwt.SigningMethodEdDSA, claims)
		signed, err := token.SignedString(private)
		if err != nil {
			t.Fatal(err)
		}
		return signed
	}
	address := "0x5aaeb6053f3e94c9b9a09f33669435e7ef1beaed"
	for _, issued := range []*jwt.NumericDate{nil, jwt.NewNumericDate(now.Add(-29 * 24 * time.Hour)), jwt.NewNumericDate(now.Add(time.Minute))} {
		_, err := ParseSession(sign(userClaims{
			RegisteredClaims: jwt.RegisteredClaims{IssuedAt: issued, ExpiresAt: jwt.NewNumericDate(now.Add(time.Hour))},
			UserID:           42, EthereumAddress: address,
		}), public, now)
		if !errors.Is(err, ErrSession) {
			t.Fatal("accepted invalid or legacy session")
		}
	}
	session, err := ParseSession(sign(userClaims{
		RegisteredClaims: jwt.RegisteredClaims{IssuedAt: jwt.NewNumericDate(now), ExpiresAt: jwt.NewNumericDate(now.Add(time.Hour))},
		UserID:           42,
		EthereumAddress:  address,
		Role:             "USER",
	}), public, now)
	if err != nil || session.UserID != "42" || session.Address != "0x5aAeb6053F3E94C9b9A09f33669435E7Ef1BeAed" {
		t.Fatalf("session = %+v, %v", session, err)
	}
	_, err = ParseSession(sign(userClaims{
		RegisteredClaims: jwt.RegisteredClaims{IssuedAt: jwt.NewNumericDate(now), ExpiresAt: jwt.NewNumericDate(now.Add(time.Hour))},
		UserID:           42,
		EthereumAddress:  address,
		Service:          true,
	}), public, now)
	if !errors.Is(err, ErrServiceToken) {
		t.Fatalf("service token err = %v", err)
	}
	_, err = ParseSession(sign(userClaims{
		RegisteredClaims: jwt.RegisteredClaims{IssuedAt: jwt.NewNumericDate(now), ExpiresAt: jwt.NewNumericDate(now.Add(-time.Minute))},
		UserID:           42,
		EthereumAddress:  address,
	}), public, now)
	if !errors.Is(err, ErrSession) {
		t.Fatalf("expired err = %v", err)
	}
	_, err = ParseSession(sign(userClaims{
		RegisteredClaims: jwt.RegisteredClaims{IssuedAt: jwt.NewNumericDate(now), ExpiresAt: jwt.NewNumericDate(now.Add(time.Hour))},
		EthereumAddress:  address,
	}), public, now)
	if !errors.Is(err, ErrSession) {
		t.Fatalf("zero user err = %v", err)
	}
}

func TestCursorScope(t *testing.T) {
	const secret = "dev-only-cursor-secret-32-bytes!!"
	now := time.Date(2026, 10, 17, 12, 0, 0, 0, time.UTC)
	token, err := IssueCursor(secret, Cursor{
		Environment: "dev",
		UserID:      "42",
		FeedVersion: 1,
		Watermark:   9,
		Revision:    4,
		ExpiresAt:   now.Add(time.Hour),
	})
	if err != nil {
		t.Fatal(err)
	}
	opened, err := OpenCursor(secret, "dev", "42", 1, token, now)
	if err != nil || opened.Watermark != 9 || opened.Revision != 4 {
		t.Fatalf("opened = %+v, %v", opened, err)
	}
	if _, err := OpenCursor(secret, "dev", "7", 1, token, now); !errors.Is(err, ErrCursorRejected) {
		t.Fatalf("foreign user err = %v", err)
	}
	if _, err := OpenCursor(secret, "prod", "42", 1, token, now); !errors.Is(err, ErrCursorRejected) {
		t.Fatalf("foreign env err = %v", err)
	}
	if _, err := OpenCursor(secret, "dev", "42", 2, token, now); !errors.Is(err, ErrCursorExpired) {
		t.Fatalf("feed mismatch err = %v", err)
	}
	if _, err := OpenCursor(secret, "dev", "42", 1, token, now.Add(2*time.Hour)); !errors.Is(err, ErrCursorExpired) {
		t.Fatalf("expired err = %v", err)
	}
	start, err := StartCursor(secret, "dev", "42", 1, time.Hour, now)
	if err != nil {
		t.Fatal(err)
	}
	opened, err = OpenCursor(secret, "dev", "42", 1, start, now)
	if err != nil || opened.Watermark != 0 || opened.Revision != 0 {
		t.Fatalf("start = %+v, %v", opened, err)
	}
}

func TestRealtimeTokenCapsAtSessionExpiry(t *testing.T) {
	now := time.Date(2026, 10, 17, 12, 0, 0, 0, time.UTC)
	issued, err := IssueRealtimeToken("dev-only-centrifugo-hmac-secret-32b", "notifications", "42", now.Add(10*time.Minute), now, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if !issued.ExpiresAt.Equal(now.Add(10 * time.Minute)) {
		t.Fatalf("expires = %s", issued.ExpiresAt)
	}
	parser := jwt.NewParser(
		jwt.WithValidMethods([]string{jwt.SigningMethodHS256.Alg()}),
		jwt.WithTimeFunc(func() time.Time { return now }),
	)
	parsed, err := parser.ParseWithClaims(issued.Token, &jwt.RegisteredClaims{}, func(token *jwt.Token) (any, error) {
		return []byte("dev-only-centrifugo-hmac-secret-32b"), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	claims, ok := parsed.Claims.(*jwt.RegisteredClaims)
	if !ok {
		t.Fatal("claims type")
	}
	if claims.Subject != "42" || len(claims.Audience) != 1 || claims.Audience[0] != "notifications" {
		t.Fatalf("claims = %+v", claims)
	}
}
