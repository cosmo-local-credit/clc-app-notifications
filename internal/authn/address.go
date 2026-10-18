package authn

import (
	"encoding/hex"
	"fmt"
	"strings"

	"golang.org/x/crypto/sha3"
)

const (
	zeroAddress = "0x0000000000000000000000000000000000000000"
)

// CanonicalAddress returns the EIP-55 form of a 20-byte hex address.
func CanonicalAddress(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	body := strings.TrimPrefix(trimmed, "0x")
	body = strings.TrimPrefix(body, "0X")
	if len(body) != 40 {
		return "", fmt.Errorf("address length")
	}
	decoded, err := hex.DecodeString(body)
	if err != nil || len(decoded) != 20 {
		return "", fmt.Errorf("address hex")
	}
	lower := strings.ToLower(body)
	hash := sha3.NewLegacyKeccak256()
	_, _ = hash.Write([]byte(lower))
	sum := hash.Sum(nil)
	var b strings.Builder
	b.Grow(42)
	b.WriteString("0x")
	for i := 0; i < len(lower); i++ {
		ch := lower[i]
		if ch >= '0' && ch <= '9' {
			b.WriteByte(ch)
			continue
		}
		nibble := sum[i/2]
		if i%2 == 0 {
			nibble >>= 4
		} else {
			nibble &= 0x0f
		}
		if nibble >= 8 {
			b.WriteByte(ch - 32)
		} else {
			b.WriteByte(ch)
		}
	}
	return b.String(), nil
}

// SameAddress reports whether two addresses are the same account.
func SameAddress(a, b string) bool {
	left, errA := CanonicalAddress(a)
	right, errB := CanonicalAddress(b)
	if errA != nil || errB != nil {
		return false
	}
	return left == right
}

// IsZeroAddress reports whether raw is the zero address.
func IsZeroAddress(raw string) bool {
	canonical, err := CanonicalAddress(raw)
	if err != nil {
		return false
	}
	return strings.EqualFold(canonical, zeroAddress)
}
