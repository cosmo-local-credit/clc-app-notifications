package bridge

import (
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"time"
	"unicode/utf8"
)

type (
	// Event is one eth-tracker publication. Amounts stay JSON strings.
	Event struct {
		Block           uint64                     `json:"block"`
		ContractAddress string                     `json:"contractAddress"`
		Success         bool                       `json:"success"`
		Timestamp       uint64                     `json:"timestamp"`
		TxHash          string                     `json:"transactionHash"`
		TxType          string                     `json:"transactionType"`
		Payload         map[string]json.RawMessage `json:"payload"`
		Index           uint                       `json:"index"`
	}

	// Plan is the routing decision for one valid event.
	Plan struct {
		Ignore   bool
		Reason   string
		Address  string
		Kind     string
		Severity string
		Transfer *transferFields
		Swap     *swapRecord
	}

	transferFields struct {
		Contract string
		From     string
		To       string
		Value    string
	}

	// swapRecord is stored and does not notify.
	swapRecord struct {
		TxHash    string
		Pool      string
		Initiator string
	}
)

const (
	subjectTransfer     = "TRACKER.TOKEN_TRANSFER"
	subjectSwap         = "TRACKER.POOL_SWAP"
	subjectTransferFrom = "TRACKER.TOKEN_TRANSFER_FROM"
	subjectDeposit      = "TRACKER.POOL_DEPOSIT"
	typeTransfer        = "TOKEN_TRANSFER"
	typeSwap            = "POOL_SWAP"
	typeTransferFrom    = "TOKEN_TRANSFER_FROM"
	typeDeposit         = "POOL_DEPOSIT"
)

// ParseEvent decodes a tracker payload. A JSON number amount is rejected later.
func ParseEvent(raw []byte) (Event, error) {
	var ev Event
	if err := json.Unmarshal(raw, &ev); err != nil {
		return Event{}, fmt.Errorf("event json: %w", err)
	}
	return ev, nil
}

// Route validates the event and chooses the recipient address. Malformed input returns an error.
func Route(subject string, ev Event, now time.Time, skew time.Duration) (Plan, error) {
	if err := validateCommon(subject, ev, now, skew); err != nil {
		return Plan{}, err
	}
	if !ev.Success {
		return Plan{Ignore: true, Reason: "unsuccessful"}, nil
	}
	switch ev.TxType {
	case typeTransferFrom, typeDeposit:
		return Plan{Ignore: true, Reason: "disabled"}, nil
	case typeTransfer:
		return routeTransfer(ev)
	case typeSwap:
		return routeSwap(ev)
	default:
		return Plan{}, fmt.Errorf("transaction type %s", ev.TxType)
	}
}

func validateCommon(subject string, ev Event, now time.Time, skew time.Duration) error {
	if !subjectMatches(subject, ev.TxType) {
		return fmt.Errorf("subject %s does not match %s", subject, ev.TxType)
	}
	if ev.TxHash == "" || !hexPrefixed(ev.TxHash, 32) {
		return fmt.Errorf("transaction hash")
	}
	if ev.Timestamp == 0 || ev.Timestamp > uint64(math.MaxInt64) {
		return fmt.Errorf("timestamp")
	}
	eventTime := time.Unix(int64(ev.Timestamp), 0).UTC()
	if eventTime.After(now.Add(skew)) {
		return fmt.Errorf("timestamp is in the future")
	}
	return nil
}

func subjectMatches(subject, txType string) bool {
	switch txType {
	case typeTransfer:
		return subject == subjectTransfer
	case typeSwap:
		return subject == subjectSwap
	case typeTransferFrom:
		return subject == subjectTransferFrom
	case typeDeposit:
		return subject == subjectDeposit
	default:
		return false
	}
}

func routeTransfer(ev Event) (Plan, error) {
	from, err := payloadString(ev, "from")
	if err != nil {
		return Plan{}, err
	}
	to, err := payloadString(ev, "to")
	if err != nil {
		return Plan{}, err
	}
	value, err := payloadString(ev, "value")
	if err != nil {
		return Plan{}, err
	}
	if !hexPrefixed(ev.ContractAddress, 20) || !hexPrefixed(from, 20) || !hexPrefixed(to, 20) {
		return Plan{}, fmt.Errorf("transfer address")
	}
	if !positiveInteger(value) {
		if integerString(value) {
			return Plan{Ignore: true, Reason: "zero value"}, nil
		}
		return Plan{}, fmt.Errorf("transfer value")
	}
	plan := Plan{
		Address:  to,
		Kind:     "voucher.received",
		Severity: "medium",
		Transfer: &transferFields{Contract: ev.ContractAddress, From: from, To: to, Value: value},
	}
	return plan, nil
}

func routeSwap(ev Event) (Plan, error) {
	initiator, err := payloadString(ev, "initiator")
	if err != nil {
		return Plan{}, err
	}
	tokenIn, err := payloadString(ev, "tokenIn")
	if err != nil {
		return Plan{}, err
	}
	tokenOut, err := payloadString(ev, "tokenOut")
	if err != nil {
		return Plan{}, err
	}
	amountIn, err := payloadString(ev, "amountIn")
	if err != nil {
		return Plan{}, err
	}
	amountOut, err := payloadString(ev, "amountOut")
	if err != nil {
		return Plan{}, err
	}
	if !hexPrefixed(ev.ContractAddress, 20) || !hexPrefixed(initiator, 20) || !hexPrefixed(tokenIn, 20) || !hexPrefixed(tokenOut, 20) {
		return Plan{}, fmt.Errorf("swap address")
	}
	if !positiveInteger(amountIn) || !positiveInteger(amountOut) {
		return Plan{}, fmt.Errorf("swap amount")
	}
	return Plan{
		Swap: &swapRecord{
			TxHash:    strings.ToLower(ev.TxHash),
			Pool:      strings.ToLower(ev.ContractAddress),
			Initiator: strings.ToLower(initiator),
		},
	}, nil
}

func payloadString(ev Event, key string) (string, error) {
	raw, ok := ev.Payload[key]
	if !ok {
		return "", fmt.Errorf("payload %s", key)
	}
	var value string
	if err := json.Unmarshal(raw, &value); err != nil {
		return "", fmt.Errorf("payload %s is not a string", key)
	}
	if strings.TrimSpace(value) == "" {
		return "", fmt.Errorf("payload %s is empty", key)
	}
	return value, nil
}

func positiveInteger(raw string) bool {
	return integerString(raw) && strings.Trim(raw, "0") != ""
}

func integerString(raw string) bool {
	if raw == "" || utf8.RuneCountInString(raw) > 78 {
		return false
	}
	for _, r := range raw {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

func hexPrefixed(raw string, size int) bool {
	body := strings.TrimPrefix(raw, "0x")
	body = strings.TrimPrefix(body, "0X")
	if len(body) != size*2 || strings.HasPrefix(raw, "0X") {
		return false
	}
	for _, r := range body {
		switch {
		case r >= '0' && r <= '9':
		case r >= 'a' && r <= 'f':
		case r >= 'A' && r <= 'F':
		default:
			return false
		}
	}
	return strings.HasPrefix(raw, "0x") || strings.HasPrefix(raw, "0X")
}
