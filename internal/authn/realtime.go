package authn

import (
	"fmt"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

type (
	// RealtimeToken is a Centrifugo connection JWT for one user.
	RealtimeToken struct {
		Token     string
		ExpiresAt time.Time
	}
)

// IssueRealtimeToken signs a one-hour Centrifugo JWT capped by the session expiry.
func IssueRealtimeToken(secret, audience, userID string, sessionExpiry, now time.Time, ttl time.Duration) (RealtimeToken, error) {
	expires := now.Add(ttl)
	if sessionExpiry.Before(expires) {
		expires = sessionExpiry
	}
	if !expires.After(now) {
		return RealtimeToken{}, fmt.Errorf("session is expired")
	}
	claims := jwt.RegisteredClaims{
		Subject:   userID,
		Audience:  jwt.ClaimStrings{audience},
		ExpiresAt: jwt.NewNumericDate(expires),
		IssuedAt:  jwt.NewNumericDate(now),
	}
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	signed, err := token.SignedString([]byte(secret))
	if err != nil {
		return RealtimeToken{}, err
	}
	return RealtimeToken{Token: signed, ExpiresAt: expires.UTC()}, nil
}
