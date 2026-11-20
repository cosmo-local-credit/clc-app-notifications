// Package policy is the v1 kind, timing, and copy rules.
package policy

import (
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/cosmo-local-credit/clc-notifications/internal/util"
	"github.com/cosmo-local-credit/clc-notifications/pkg/api"
	"github.com/shopspring/decimal"
)

type (
	// Severity is the backend display-wait class. The frontend owns priority.
	Severity string

	// Policy is the configured timing for each kind.
	Policy struct {
		ClockSkew time.Duration
		Kinds     map[string]Kind
	}

	// Kind is one notification kind.
	Kind struct {
		Name          string
		Severity      Severity
		DisplayWait   time.Duration
		AlertLifetime time.Duration
	}
)

const (
	// SeverityMedium is the transfer display wait.
	SeverityMedium Severity = "medium"

	// KindVoucherReceived is an incoming token transfer.
	KindVoucherReceived = api.KindVoucherReceived
	// KindMessageReceived is a new direct message.
	KindMessageReceived = api.KindMessageReceived
	// KindMessageRequest is a request to start a direct conversation.
	KindMessageRequest = api.KindMessageRequest
	// KindMessageAccepted is an accepted conversation request.
	KindMessageAccepted = api.KindMessageAccepted
	// KindHelpdeskReply is a support reply in a helpdesk conversation.
	KindHelpdeskReply          = api.KindHelpdeskReply
	KindPoolVoucherAdmitted    = api.KindPoolVoucherAdmitted
	KindSafeProposed           = api.KindSafeProposed
	KindSafeConfirmed          = api.KindSafeConfirmed
	KindSafeApproved           = api.KindSafeApproved
	KindSafeRejectionProposed  = api.KindSafeRejectionProposed
	KindSafeRejectionConfirmed = api.KindSafeRejectionConfirmed
	KindSafeRejectionApproved  = api.KindSafeRejectionApproved

	// TitleLimit is the maximum title length in characters.
	TitleLimit = 120
	// BodyLimit is the maximum body length in characters.
	BodyLimit = 240
)

// New builds the policy from configuration.
func New(cfg util.PolicyConfig) Policy {
	p := Policy{
		ClockSkew: cfg.ClockSkew,
		Kinds: map[string]Kind{
			KindVoucherReceived: {
				Name:          KindVoucherReceived,
				Severity:      SeverityMedium,
				DisplayWait:   cfg.VoucherReceived.DisplayWait,
				AlertLifetime: cfg.VoucherReceived.AlertLifetime,
			},
		},
	}
	for _, name := range []string{KindMessageReceived, KindMessageRequest, KindMessageAccepted, KindHelpdeskReply} {
		p.Kinds[name] = Kind{
			Name:          name,
			Severity:      SeverityMedium,
			DisplayWait:   cfg.Messaging.DisplayWait,
			AlertLifetime: cfg.Messaging.AlertLifetime,
		}
	}
	p.Kinds[KindPoolVoucherAdmitted] = Kind{
		Name: KindPoolVoucherAdmitted, Severity: SeverityMedium,
		DisplayWait: cfg.Messaging.DisplayWait, AlertLifetime: cfg.Messaging.AlertLifetime,
	}
	for _, name := range []string{KindSafeProposed, KindSafeConfirmed, KindSafeApproved,
		KindSafeRejectionProposed, KindSafeRejectionConfirmed, KindSafeRejectionApproved} {
		p.Kinds[name] = Kind{
			Name: name, Severity: SeverityMedium,
			DisplayWait: cfg.Messaging.DisplayWait, AlertLifetime: cfg.Messaging.AlertLifetime,
		}
	}
	return p
}

// KindOf returns the configured kind.
func (p Policy) KindOf(name string) (Kind, bool) {
	k, ok := p.Kinds[name]
	return k, ok
}

// ExpiresAt is the fixed alert deadline. A later retry must reuse it.
func ExpiresAt(eventTime time.Time, lifetime time.Duration) time.Time {
	return eventTime.Add(lifetime)
}

// FormatAmount renders an integer string with the token decimals.
func FormatAmount(raw string, decimals int) (string, error) {
	amount, err := decimal.NewFromString(raw)
	if err != nil {
		return "", fmt.Errorf("amount %q: %w", raw, err)
	}
	if decimals > 0 {
		amount = amount.Shift(-int32(decimals))
	}
	return amount.String(), nil
}

// TransferCopy builds voucher.received text. Missing metadata stays generic.
func TransferCopy(amount, symbol string, decimals int, known bool) (string, string) {
	const title = "Transfer received"
	if !known || symbol == "" || decimals < 0 {
		return title, "You received a transfer."
	}
	rendered, err := FormatAmount(amount, decimals)
	if err != nil {
		return title, "You received a transfer."
	}
	body := "You received " + rendered + " " + symbol + "."
	if utf8.RuneCountInString(body) > BodyLimit || utf8.RuneCountInString(symbol) > 32 {
		return title, "You received a transfer."
	}
	return title, body
}

// TransferTarget is the in-app path for a voucher, or /wallet.
func TransferTarget(contract string) string {
	if contract == "" {
		return "/wallet"
	}
	return "/vouchers/" + contract
}

// WithinSkew reports whether eventTime is not past now by more than skew.
func WithinSkew(eventTime, now time.Time, skew time.Duration) bool {
	return !eventTime.After(now.Add(skew))
}

// LimitText rejects a title or body outside the wire limits.
func LimitText(title, body string) error {
	if strings.TrimSpace(title) == "" || utf8.RuneCountInString(title) > TitleLimit {
		return fmt.Errorf("title length")
	}
	if strings.TrimSpace(body) == "" || utf8.RuneCountInString(body) > BodyLimit {
		return fmt.Errorf("body length")
	}
	return nil
}
