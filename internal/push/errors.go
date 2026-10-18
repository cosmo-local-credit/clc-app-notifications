// Package push sends Web Push and rejects unsafe endpoints.
package push

import (
	"errors"
	"fmt"
	"time"
)

type (
	// Error is a classified push failure.
	Error struct {
		Status     int
		RetryAfter time.Duration
		permanent  bool
		gone       bool
		err        error
	}
)

// Error returns the provider failure text.
func (e *Error) Error() string {
	if e == nil {
		return ""
	}
	if e.err != nil {
		return e.err.Error()
	}
	return fmt.Sprintf("push status %d", e.Status)
}

// Unwrap returns the wrapped error.
func (e *Error) Unwrap() error { return e.err }

// IsPermanent reports a failure that retries cannot fix.
func IsPermanent(err error) bool {
	var pe *Error
	return errors.As(err, &pe) && pe.permanent
}

// IsGone reports a 404 or 410 subscription.
func IsGone(err error) bool {
	var pe *Error
	return errors.As(err, &pe) && pe.gone
}

// RetryAfter returns a rate-limit delay when the provider sent one.
func RetryAfter(err error) (time.Duration, bool) {
	var pe *Error
	if errors.As(err, &pe) && pe.RetryAfter > 0 {
		return pe.RetryAfter, true
	}
	return 0, false
}
