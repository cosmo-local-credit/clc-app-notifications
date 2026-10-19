package bridge

import (
	"strings"
	"testing"
	"time"

	"github.com/cosmo-local-credit/clc-notifications/internal/authn"
)

func TestRouteTransferAndSwap(t *testing.T) {
	now := time.Unix(1_700_000_000, 0).UTC()
	from := "0x1111111111111111111111111111111111111111"
	to := "0x2222222222222222222222222222222222222222"
	raw := `{
		"block": 1,
		"contractAddress": "0x3333333333333333333333333333333333333333",
		"success": true,
		"timestamp": 1700000000,
		"transactionHash": "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		"transactionType": "TOKEN_TRANSFER",
		"payload": {"from": "` + from + `", "to": "` + to + `", "value": "100"},
		"index": 2
	}`
	ev, err := ParseEvent([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	plan, err := Route(subjectTransfer, ev, now, time.Minute)
	if err != nil || plan.Ignore || plan.Kind != "voucher.received" || plan.Address != to {
		t.Fatalf("plan = %+v, %v", plan, err)
	}
	if eventID(ev) != ev.TxHash+":2" {
		t.Fatalf("event id = %s", eventID(ev))
	}
	ev.Payload["value"] = []byte(`"0"`)
	plan, err = Route(subjectTransfer, ev, now, time.Minute)
	if err != nil || !plan.Ignore || plan.Reason != "zero value" {
		t.Fatalf("zero = %+v, %v", plan, err)
	}
	ev.Payload["value"] = []byte(`"100"`)
	plan, err = Route(subjectTransfer, ev, now, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	self := plan
	self.Transfer.From = self.Transfer.To
	if !(&Bridge{}).ignoredTransfer(self) {
		t.Fatal("self transfer")
	}
	ev.Success = false
	plan, err = Route(subjectTransfer, ev, now, time.Minute)
	if err != nil || !plan.Ignore || plan.Reason != "unsuccessful" {
		t.Fatalf("unsuccessful = %+v, %v", plan, err)
	}
}

func TestRouteRejectsNumbersAndFutureTime(t *testing.T) {
	now := time.Unix(1_700_000_000, 0).UTC()
	raw := `{
		"success": true,
		"timestamp": 1700000000,
		"transactionHash": "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		"transactionType": "TOKEN_TRANSFER",
		"contractAddress": "0x3333333333333333333333333333333333333333",
		"payload": {"from": "0x1111111111111111111111111111111111111111", "to": "0x2222222222222222222222222222222222222222", "value": 100},
		"index": 0
	}`
	ev, err := ParseEvent([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Route(subjectTransfer, ev, now, time.Minute); err == nil {
		t.Fatal("json number was accepted")
	}
	ev, err = ParseEvent([]byte(strings.Replace(raw, "100", `"100"`, 1)))
	if err != nil {
		t.Fatal(err)
	}
	ev.Timestamp = uint64(now.Add(time.Hour).Unix())
	if _, err := Route(subjectTransfer, ev, now, time.Minute); err == nil {
		t.Fatal("future timestamp was accepted")
	}
	ev.TxType = typeTransferFrom
	ev.Timestamp = uint64(now.Unix())
	plan, err := Route(subjectTransferFrom, ev, now, time.Minute)
	if err != nil || !plan.Ignore || plan.Reason != "disabled" {
		t.Fatalf("disabled = %+v, %v", plan, err)
	}
	if !authn.SameAddress(ev.ContractAddress, ev.ContractAddress) {
		t.Fatal("address helper")
	}
}

func TestRouteSwap(t *testing.T) {
	now := time.Unix(1_700_000_000, 0).UTC()
	raw := `{
		"success": true,
		"timestamp": 1700000000,
		"transactionHash": "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
		"transactionType": "POOL_SWAP",
		"payload": {
			"initiator": "0x1111111111111111111111111111111111111111",
			"tokenIn": "0x3333333333333333333333333333333333333333",
			"tokenOut": "0x4444444444444444444444444444444444444444",
			"amountIn": "5",
			"amountOut": "9"
		},
		"index": 1
	}`
	ev, err := ParseEvent([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	ev.ContractAddress = "0xABCDEFABCDEFABCDEFABCDEFABCDEFABCDEFABCD"
	plan, err := Route(subjectSwap, ev, now, time.Minute)
	if err != nil || plan.Ignore || plan.Kind != "" || plan.Swap == nil {
		t.Fatalf("swap = %+v, %v", plan, err)
	}
	if plan.Swap.Initiator != "0x1111111111111111111111111111111111111111" ||
		plan.Swap.Pool != "0xabcdefabcdefabcdefabcdefabcdefabcdefabcd" ||
		plan.Swap.TxHash != ev.TxHash {
		t.Fatalf("swap record = %+v", plan.Swap)
	}
	if _, err := Route(subjectTransfer, ev, now, time.Minute); err == nil {
		t.Fatal("subject mismatch")
	}
}
