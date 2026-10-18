package worker

import (
	"errors"
	"testing"
	"time"

	"github.com/cosmo-local-credit/clc-notifications/internal/push"
	"github.com/wafer-labs/cyclone"
)

func TestClassifyPush(t *testing.T) {
	limited := &push.Error{RetryAfter: time.Second}
	if errors.Is(classifyPush(limited), limited) {
		t.Fatal("snooze wrapped the provider error")
	}
	plain := errors.New("down")
	if !errors.Is(classifyPush(plain), plain) {
		t.Fatal("transient error changed")
	}
	if classifyPush(nil) != nil {
		t.Fatal("nil error")
	}
	if err := SignalRun(t.Context(), nil, cyclone.RunID("1"), "displayed"); err != nil {
		t.Fatal(err)
	}
	if err := SignalRun(t.Context(), nil, "", "displayed"); err != nil {
		t.Fatal(err)
	}
}
