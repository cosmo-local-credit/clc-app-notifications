package push

import (
	"errors"
	"net"
	"testing"
	"time"
)

func TestValidateEndpoint(t *testing.T) {
	ok := []string{
		"https://fcm.googleapis.com/fcm/send/abc",
		"https://updates.push.services.mozilla.com/wpush/v2/abc",
		"https://web.push.apple.com/abc",
		"https://wns.notify.windows.com/abc",
	}
	for _, endpoint := range ok {
		if err := ValidateEndpoint(endpoint, false); err != nil {
			t.Fatalf("%s: %v", endpoint, err)
		}
	}
	bad := []string{
		"http://fcm.googleapis.com/abc",
		"https://user:pass@fcm.googleapis.com/abc",
		"https://8.8.8.8/abc",
		"https://evil.example/abc",
		"https://fcm.googleapis.com:8443/abc",
	}
	for _, endpoint := range bad {
		if err := ValidateEndpoint(endpoint, false); err == nil {
			t.Fatalf("accepted %s", endpoint)
		}
	}
	if err := ValidateEndpoint("http://127.0.0.1/abc", true); err != nil {
		t.Fatal(err)
	}
}

func TestCheckResolvedBlocksReservedRanges(t *testing.T) {
	blocked := []string{"127.0.0.1", "10.1.2.3", "100.64.0.1", "198.18.0.1", "169.254.1.1", "::1"}
	for _, raw := range blocked {
		if err := CheckResolved([]net.IP{net.ParseIP(raw)}); err == nil {
			t.Fatalf("allowed %s", raw)
		}
	}
	if err := CheckResolved([]net.IP{net.ParseIP("8.8.8.8")}); err != nil {
		t.Fatal(err)
	}
	if err := CheckResolved(nil); err == nil {
		t.Fatal("empty address list")
	}
}

func TestRemainingTTLAndTopic(t *testing.T) {
	now := time.Date(2026, 10, 17, 12, 0, 0, 0, time.UTC)
	if got := RemainingTTL(now, now.Add(90*time.Second)); got != 90 {
		t.Fatalf("ttl = %d", got)
	}
	if got := RemainingTTL(now, now); got != 0 {
		t.Fatalf("expired ttl = %d", got)
	}
	if got := RemainingTTL(now, now.Add(200*time.Millisecond)); got != 1 {
		t.Fatalf("short ttl = %d", got)
	}
	id := "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
	if got := TopicFor(id); len(got) != 32 || got != "aaaaaaaabbbbccccddddeeeeeeeeeeee" {
		t.Fatalf("topic = %s", got)
	}
}

func TestErrorClass(t *testing.T) {
	gone := &Error{Status: 410, gone: true, err: errors.New("gone")}
	if !IsGone(gone) || IsPermanent(gone) {
		t.Fatal("gone class")
	}
	permanent := &Error{permanent: true, err: errors.New("bad")}
	if !IsPermanent(permanent) {
		t.Fatal("permanent class")
	}
	limited := &Error{RetryAfter: 3 * time.Second, err: errors.New("slow")}
	delay, ok := RetryAfter(limited)
	if !ok || delay != 3*time.Second {
		t.Fatalf("retry = %s %v", delay, ok)
	}
}
