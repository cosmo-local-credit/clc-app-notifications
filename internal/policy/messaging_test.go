package policy

import (
	"strings"
	"testing"
	"time"

	"github.com/cosmo-local-credit/clc-notifications/internal/util"
)

func TestMessagingCopy(t *testing.T) {
	tests := []struct {
		kind, sender, title, body string
	}{
		{KindMessageReceived, "amina", "New message", "amina sent you a message."},
		{KindMessageRequest, "amina", "Message request", "amina wants to message you."},
		{KindMessageAccepted, "amina", "Request accepted", "amina accepted your message request."},
		{KindHelpdeskReply, "ignored", "Support replied", "Support sent you a message."},
	}
	for _, tc := range tests {
		title, body, ok := MessagingCopy(tc.kind, tc.sender)
		if !ok || title != tc.title || body != tc.body {
			t.Fatalf("%s = %q %q %v", tc.kind, title, body, ok)
		}
		if err := LimitText(title, body); err != nil {
			t.Fatalf("%s: %v", tc.kind, err)
		}
	}
	if _, _, ok := MessagingCopy(KindVoucherReceived, "amina"); ok {
		t.Fatal("voucher kind has messaging copy")
	}
	long := strings.Repeat("ŵ", senderLimit)
	if _, body, _ := MessagingCopy(KindMessageAccepted, SenderName(long)); LimitText("t", body) != nil {
		t.Fatalf("longest sender overflows: %d", len(body))
	}
}

func TestSenderName(t *testing.T) {
	for raw, want := range map[string]string{
		"  amina ":                         "amina",
		"":                                 SenderFallback,
		"   ":                              SenderFallback,
		"bad\nname":                        SenderFallback,
		"rtl\u202eeman":                    SenderFallback,
		strings.Repeat("a", senderLimit):   strings.Repeat("a", senderLimit),
		strings.Repeat("a", senderLimit+1): SenderFallback,
		"Ñandú Café":                       "Ñandú Café",
	} {
		if got := SenderName(raw); got != want {
			t.Fatalf("SenderName(%q) = %q", raw, got)
		}
	}
}

func TestMessagingTimingAndTarget(t *testing.T) {
	p := New(util.PolicyConfig{Messaging: util.KindPolicy{DisplayWait: 10 * time.Second, AlertLifetime: time.Hour}})
	for _, name := range []string{KindMessageReceived, KindMessageRequest, KindMessageAccepted, KindHelpdeskReply} {
		kind, ok := p.KindOf(name)
		if !ok || kind.Severity != SeverityMedium || kind.DisplayWait != 10*time.Second || kind.AlertLifetime != time.Hour {
			t.Fatalf("%s = %+v %v", name, kind, ok)
		}
	}
	if got := MessageTarget(123); got != "/messages/123" {
		t.Fatalf("target = %s", got)
	}
	now := time.Date(2026, 11, 9, 10, 0, 0, 0, time.UTC)
	fresh := now.Add(-9 * time.Minute)
	if got := MessagingExpiresAt(fresh, now, time.Hour, 10*time.Minute); !got.Equal(fresh.Add(time.Hour)) {
		t.Fatalf("fresh expires = %s", got)
	}
	old := now.Add(-11 * time.Minute)
	if got := MessagingExpiresAt(old, now, time.Hour, 10*time.Minute); got.After(now) || !Stale(old, now, 10*time.Minute) {
		t.Fatalf("stale expires = %s", got)
	}
}
