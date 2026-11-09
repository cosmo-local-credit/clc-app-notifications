package authn

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"time"
)

type (
	// Cursor is an inbox position scoped to one environment and user.
	// KindsEpoch is the installation's declared-kinds epoch when the cursor was issued.
	Cursor struct {
		Environment string
		UserID      string
		FeedVersion int
		Watermark   int64
		Revision    int64
		KindsEpoch  int64
		ExpiresAt   time.Time
	}

	cursorPayload struct {
		Environment string `json:"e"`
		UserID      string `json:"u"`
		FeedVersion int    `json:"v"`
		Watermark   int64  `json:"w"`
		Revision    int64  `json:"r"`
		KindsEpoch  int64  `json:"k,omitempty"`
		ExpiresAt   int64  `json:"exp"`
	}
)

var (
	// ErrCursorRejected is a cursor for another user, environment, or a bad MAC.
	ErrCursorRejected = errors.New("cursor rejected")
	// ErrCursorExpired is a valid cursor past its lifetime. Callers reset the feed.
	ErrCursorExpired = errors.New("cursor expired")
)

// IssueCursor signs a cursor. The secret is the deployment MAC key.
func IssueCursor(secret string, c Cursor) (string, error) {
	payload := cursorPayload{
		Environment: c.Environment,
		UserID:      c.UserID,
		FeedVersion: c.FeedVersion,
		Watermark:   c.Watermark,
		Revision:    c.Revision,
		KindsEpoch:  c.KindsEpoch,
		ExpiresAt:   c.ExpiresAt.Unix(),
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	mac := sign(secret, raw)
	return base64.RawURLEncoding.EncodeToString(raw) + "." + base64.RawURLEncoding.EncodeToString(mac), nil
}

// OpenCursor checks the MAC and scope. An expired token returns ErrCursorExpired.
func OpenCursor(secret, environment, userID string, feedVersion int, token string, now time.Time) (Cursor, error) {
	encoded, macPart, ok := splitCursor(token)
	if !ok {
		return Cursor{}, ErrCursorRejected
	}
	raw, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		return Cursor{}, ErrCursorRejected
	}
	got, err := base64.RawURLEncoding.DecodeString(macPart)
	if err != nil {
		return Cursor{}, ErrCursorRejected
	}
	if !hmac.Equal(got, sign(secret, raw)) {
		return Cursor{}, ErrCursorRejected
	}
	var payload cursorPayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		return Cursor{}, ErrCursorRejected
	}
	if payload.Environment != environment || payload.UserID != userID {
		return Cursor{}, ErrCursorRejected
	}
	cursor := Cursor{
		Environment: payload.Environment,
		UserID:      payload.UserID,
		FeedVersion: payload.FeedVersion,
		Watermark:   payload.Watermark,
		Revision:    payload.Revision,
		KindsEpoch:  payload.KindsEpoch,
		ExpiresAt:   time.Unix(payload.ExpiresAt, 0).UTC(),
	}
	// A feed change is a reset, same as an expired cursor. It is not another user.
	if payload.FeedVersion != feedVersion || !cursor.ExpiresAt.After(now) {
		return cursor, ErrCursorExpired
	}
	return cursor, nil
}

// StartCursor is the registration cursor. It is the start of the feed.
func StartCursor(secret, environment, userID string, feedVersion int, ttl time.Duration, now time.Time) (string, error) {
	return IssueCursor(secret, Cursor{
		Environment: environment,
		UserID:      userID,
		FeedVersion: feedVersion,
		ExpiresAt:   now.Add(ttl),
	})
}

func sign(secret string, raw []byte) []byte {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(raw)
	return mac.Sum(nil)
}

func splitCursor(token string) (string, string, bool) {
	for i := 0; i < len(token); i++ {
		if token[i] == '.' {
			if i == 0 || i == len(token)-1 {
				return "", "", false
			}
			return token[:i], token[i+1:], true
		}
	}
	return "", "", false
}
