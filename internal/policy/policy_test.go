package policy

import (
	"strings"
	"testing"
	"time"

	"github.com/cosmo-local-credit/clc-notifications/internal/util"
)

func TestNewUsesConfiguredTiming(t *testing.T) {
	p := New(util.PolicyConfig{
		ClockSkew: time.Minute,
		VoucherReceived: util.KindPolicy{
			DisplayWait:   15 * time.Second,
			AlertLifetime: time.Hour,
		},
	})
	voucher, ok := p.KindOf(KindVoucherReceived)
	if !ok || voucher.Severity != SeverityMedium || voucher.DisplayWait != 15*time.Second || voucher.AlertLifetime != time.Hour {
		t.Fatalf("voucher kind = %+v ok=%v", voucher, ok)
	}
	if _, ok := p.KindOf("swap.completed"); ok {
		t.Fatal("swap kind remains")
	}
	eventTime := time.Date(2026, 10, 17, 12, 0, 0, 0, time.UTC)
	if got := ExpiresAt(eventTime, voucher.AlertLifetime); !got.Equal(eventTime.Add(time.Hour)) {
		t.Fatalf("expires = %s", got)
	}
}

func TestFormatAmount(t *testing.T) {
	tests := []struct {
		raw      string
		decimals int
		want     string
	}{
		{raw: "1000000", decimals: 6, want: "1"},
		{raw: "1500000", decimals: 6, want: "1.5"},
		{raw: "10", decimals: 0, want: "10"},
	}
	for _, test := range tests {
		got, err := FormatAmount(test.raw, test.decimals)
		if err != nil || got != test.want {
			t.Fatalf("FormatAmount(%s, %d) = %q, %v", test.raw, test.decimals, got, err)
		}
	}
}

func TestCopyFallsBackWhenMetadataIsMissing(t *testing.T) {
	title, body := TransferCopy("1000000", "cUSD", 6, false)
	if title != "Transfer received" || body != "You received a transfer." {
		t.Fatalf("generic transfer = %q %q", title, body)
	}
	title, body = TransferCopy("1000000", "cUSD", 6, true)
	if title != "Transfer received" || body != "You received 1 cUSD." {
		t.Fatalf("known transfer = %q %q", title, body)
	}
	title, body = TransferCopy("1000000", strings.Repeat("S", 33), 6, true)
	if title != "Transfer received" || body != "You received a transfer." {
		t.Fatalf("long symbol = %q %q", title, body)
	}
}

func TestTransferTargetAndSkew(t *testing.T) {
	if got := TransferTarget(""); got != "/wallet" {
		t.Fatalf("empty target = %s", got)
	}
	if got := TransferTarget("0xabc"); got != "/vouchers/0xabc" {
		t.Fatalf("voucher target = %s", got)
	}
	now := time.Date(2026, 10, 17, 12, 0, 0, 0, time.UTC)
	if !WithinSkew(now.Add(time.Minute), now, 2*time.Minute) {
		t.Fatal("skew allows a short future")
	}
	if WithinSkew(now.Add(3*time.Minute), now, 2*time.Minute) {
		t.Fatal("skew rejects a far future")
	}
	if err := LimitText("title", "body"); err != nil {
		t.Fatal(err)
	}
	if err := LimitText("", "body"); err == nil {
		t.Fatal("empty title")
	}
}
