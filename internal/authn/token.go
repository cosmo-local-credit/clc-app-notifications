package authn

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"strings"
)

const (
	// DeviceTokenHeader carries the installation secret. Store only its hash.
	DeviceTokenHeader = "X-Notification-Device-Token"
)

// HashDeviceToken hashes a 32-byte installation token from hex or base64.
func HashDeviceToken(header string) ([]byte, error) {
	value := strings.TrimSpace(header)
	if value == "" {
		return nil, fmt.Errorf("missing device token")
	}
	raw, err := decodeToken(value)
	if err != nil {
		return nil, err
	}
	if len(raw) != 32 {
		return nil, fmt.Errorf("device token must be 32 bytes")
	}
	sum := sha256.Sum256(raw)
	return sum[:], nil
}

func decodeToken(value string) ([]byte, error) {
	if len(value) == 64 {
		if raw, err := hex.DecodeString(value); err == nil {
			return raw, nil
		}
	}
	if raw, err := base64.RawURLEncoding.DecodeString(value); err == nil {
		return raw, nil
	}
	if raw, err := base64.URLEncoding.DecodeString(value); err == nil {
		return raw, nil
	}
	if raw, err := base64.StdEncoding.DecodeString(value); err == nil {
		return raw, nil
	}
	return nil, fmt.Errorf("device token encoding")
}
