package policy

import (
	"fmt"
	"slices"

	"github.com/cosmo-local-credit/clc-notifications/pkg/api"
)

const (
	kindNameLimit = 64
)

// DeclaredKinds normalizes the kinds a client says it can parse. Nil is the v1 set.
// The result is sorted and has no duplicates.
func DeclaredKinds(raw []string) ([]string, error) {
	if raw == nil {
		raw = api.V1Kinds()
	}
	if len(raw) > api.MaxDeclaredKinds {
		return nil, fmt.Errorf("more than %d kinds", api.MaxDeclaredKinds)
	}
	out := make([]string, 0, len(raw))
	for _, kind := range raw {
		if !validKindName(kind) {
			return nil, fmt.Errorf("kind %q", kind)
		}
		if !slices.Contains(out, kind) {
			out = append(out, kind)
		}
	}
	slices.Sort(out)
	return out, nil
}

// validKindName accepts dot-separated lowercase segments such as message.received.
func validKindName(kind string) bool {
	if kind == "" || len(kind) > kindNameLimit || kind[0] == '.' || kind[len(kind)-1] == '.' {
		return false
	}
	previous := byte(0)
	for i := 0; i < len(kind); i++ {
		c := kind[i]
		switch {
		case c >= 'a' && c <= 'z', c >= '0' && c <= '9', c == '_', c == '-':
		case c == '.' && previous != '.':
		default:
			return false
		}
		previous = c
	}
	return true
}
