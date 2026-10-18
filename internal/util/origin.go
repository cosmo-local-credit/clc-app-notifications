package util

import (
	"strings"
)

// OriginAllowed reports whether origin matches an allowlist entry.
// A single * matches one DNS label.
func OriginAllowed(origin string, allowed []string) bool {
	for _, pattern := range allowed {
		if pattern == origin {
			return true
		}
		if wildcardOrigin(pattern, origin) {
			return true
		}
	}
	return false
}

func wildcardOrigin(pattern, origin string) bool {
	prefix, suffix, found := strings.Cut(pattern, "*")
	if !found {
		return false
	}
	if !strings.HasPrefix(origin, prefix) || !strings.HasSuffix(origin, suffix) {
		return false
	}
	label := origin[len(prefix) : len(origin)-len(suffix)]
	return label != "" && !strings.Contains(label, ".")
}
