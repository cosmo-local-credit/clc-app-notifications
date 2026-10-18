package api

import (
	"net"
	"strings"
	"sync"
	"time"

	"github.com/labstack/echo/v5"
)

type (
	limiter struct {
		mu     sync.Mutex
		hits   map[string][]time.Time
		limit  int
		window time.Duration
	}
)

func newLimiter(limit int) *limiter {
	if limit < 1 {
		limit = 1
	}
	return &limiter{hits: map[string][]time.Time{}, limit: limit, window: time.Minute}
}

func (l *limiter) allow(key string, now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.hits) > 10000 {
		l.hits = map[string][]time.Time{}
	}
	cutoff := now.Add(-l.window)
	prev := l.hits[key]
	kept := make([]time.Time, 0, len(prev)+1)
	for _, hit := range prev {
		if hit.After(cutoff) {
			kept = append(kept, hit)
		}
	}
	if len(kept) >= l.limit {
		l.hits[key] = kept
		return false
	}
	l.hits[key] = append(kept, now)
	return true
}

func clientIP(c *echo.Context, trustProxy bool) string {
	remote := c.Request().RemoteAddr
	host, _, err := net.SplitHostPort(remote)
	if err != nil {
		host = remote
	}
	if !trustProxy {
		return host
	}
	forwarded := c.Request().Header.Get("X-Forwarded-For")
	if forwarded == "" {
		return host
	}
	first, _, _ := strings.Cut(forwarded, ",")
	return strings.TrimSpace(first)
}
