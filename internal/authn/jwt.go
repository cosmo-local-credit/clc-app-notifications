package authn

import (
	"crypto/ed25519"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

const (
	// CookieName is the host-only clc-core session cookie.
	CookieName = "__clc_auth"
)

type (
	// Session is a verified user cookie. Service tokens never become a session.
	Session struct {
		UserID    string
		Address   string
		Role      string
		ExpiresAt time.Time
	}

	userClaims struct {
		jwt.RegisteredClaims

		UserID          uint64 `json:"userId"`
		EthereumAddress string `json:"ethereumAddress"`
		Role            string `json:"role"`
		Service         bool   `json:"service"`
	}
)

var (
	// ErrServiceToken is a service JWT presented as a user session.
	ErrServiceToken = errors.New("service token rejected")
	// ErrSession is a user cookie that failed validation.
	ErrSession = errors.New("session rejected")
)

// PublicKey parses a PEM Ed25519 public key.
func PublicKey(pem string) (ed25519.PublicKey, error) {
	key, err := jwt.ParseEdPublicKeyFromPEM([]byte(pem))
	if err != nil {
		return nil, fmt.Errorf("public key: %w", err)
	}
	pub, ok := key.(ed25519.PublicKey)
	if !ok {
		return nil, fmt.Errorf("public key type %T", key)
	}
	return pub, nil
}

// ParseSession verifies a user cookie. It rejects service tokens and missing exp.
func ParseSession(token string, key ed25519.PublicKey, now time.Time) (Session, error) {
	parser := jwt.NewParser(
		jwt.WithValidMethods([]string{jwt.SigningMethodEdDSA.Alg()}),
		jwt.WithExpirationRequired(),
		jwt.WithTimeFunc(func() time.Time { return now }),
	)
	parsed, err := parser.ParseWithClaims(token, &userClaims{}, func(t *jwt.Token) (any, error) {
		if t.Method != jwt.SigningMethodEdDSA {
			return nil, fmt.Errorf("unexpected signing method")
		}
		return key, nil
	})
	if err != nil {
		return Session{}, fmt.Errorf("%w: %w", ErrSession, err)
	}
	if !parsed.Valid {
		return Session{}, ErrSession
	}
	claims, ok := parsed.Claims.(*userClaims)
	if !ok {
		return Session{}, ErrSession
	}
	if claims.Service {
		return Session{}, ErrServiceToken
	}
	if claims.UserID == 0 || claims.ExpiresAt == nil || claims.IssuedAt == nil ||
		claims.IssuedAt.After(now) || !claims.ExpiresAt.After(claims.IssuedAt.Time) ||
		claims.ExpiresAt.Sub(claims.IssuedAt.Time) > 2*time.Hour {
		return Session{}, ErrSession
	}
	address, err := CanonicalAddress(claims.EthereumAddress)
	if err != nil {
		return Session{}, ErrSession
	}
	return Session{
		UserID:    strconv.FormatUint(claims.UserID, 10),
		Address:   address,
		Role:      claims.Role,
		ExpiresAt: claims.ExpiresAt.Time,
	}, nil
}
