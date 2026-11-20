package messaging

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
)

const (
	testEventID = "0f8c6c1e-7b7a-4c39-9d43-2f3b1c9a0e11"
	addrAlice   = "0xAAaAaAaaAaAaAaaAaAAAAAAAAaaaAaAaAaaAaaAa"
	addrBob     = "0xbBbBBBBbbBBBbbbBbbBbbbbBBbBbbbbBbBbbBBbB"
	addrAdmin   = "0xcCCcCCCCcCCcCcccCcCcCcCCcCCCcccCCcCccCcc"
)

var (
	testNow = time.Date(2026, 11, 9, 10, 0, 0, 0, time.UTC)
)

func TestRouteSplitsAlertsFromSync(t *testing.T) {
	tests := []struct {
		name           string
		kind           string
		conversation   string
		actor          int64
		audience       string
		notify         []Delivery
		sync           []string
		conversationID int64
	}{
		{
			name: "direct message alerts the other member", kind: "message.created", conversation: "direct", actor: 1,
			audience: member(2, addrBob, true) + "," + member(1, addrAlice, false),
			notify:   []Delivery{{UserID: "2", Kind: "message.received"}}, sync: []string{"1"}, conversationID: 123,
		},
		{
			name: "helpdesk user message alerts nobody", kind: "message.created", conversation: "helpdesk", actor: 1,
			audience: member(1, addrAlice, false), sync: []string{"1"}, conversationID: 123,
		},
		{
			name: "helpdesk reply alerts the user", kind: "message.created", conversation: "helpdesk", actor: 9,
			audience: member(1, addrAlice, true), notify: []Delivery{{UserID: "1", Kind: "helpdesk.reply"}}, conversationID: 123,
		},
		{
			name: "request alerts the recipient", kind: "conversation.requested", conversation: "direct", actor: 1,
			audience: member(1, addrAlice, false) + "," + member(2, addrBob, true),
			notify:   []Delivery{{UserID: "2", Kind: "message.request"}}, sync: []string{"1"}, conversationID: 123,
		},
		{
			name: "accept alerts the requester", kind: "conversation.accepted", conversation: "direct", actor: 2,
			audience: member(1, addrAlice, true) + "," + member(2, addrBob, false),
			notify:   []Delivery{{UserID: "1", Kind: "message.accepted"}}, sync: []string{"2"}, conversationID: 123,
		},
		{
			name: "decline never alerts", kind: "conversation.declined", conversation: "direct", actor: 2,
			audience: member(1, addrAlice, true) + "," + member(2, addrBob, false), sync: []string{"1", "2"}, conversationID: 123,
		},
		{
			name: "revoke never alerts", kind: "conversation.revoked", conversation: "direct", actor: 2,
			audience: member(1, addrAlice, true), sync: []string{"1"}, conversationID: 123,
		},
		{
			name: "helpdesk status never alerts", kind: "helpdesk.status_changed", conversation: "helpdesk", actor: 9,
			audience: member(1, addrAlice, true), sync: []string{"1"}, conversationID: 123,
		},
		{
			name: "read syncs the reader", kind: "conversation.read", conversation: "direct", actor: 1,
			audience: member(1, addrAlice, false), sync: []string{"1"}, conversationID: 123,
		},
		{
			name: "block with no conversation syncs the blocker", kind: "block.changed", conversation: "", actor: 1,
			audience: member(1, addrAlice, false), sync: []string{"1"}, conversationID: 0,
		},
		{
			name: "nobody is alerted about their own message", kind: "message.created", conversation: "direct", actor: 1,
			audience: member(1, addrAlice, true), sync: []string{"1"}, conversationID: 123,
		},
		{
			name: "a repeated member keeps push", kind: "message.created", conversation: "direct", actor: 1,
			audience: member(2, addrBob, false) + "," + member(2, addrBob, true),
			notify:   []Delivery{{UserID: "2", Kind: "message.received"}}, conversationID: 123,
		},
		{
			name: "a later kind only syncs", kind: "conversation.typing", conversation: "direct", actor: 1,
			audience: member(2, addrBob, true), sync: []string{"2"}, conversationID: 123,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			raw := body(tc.kind, tc.conversation, tc.conversationID, tc.actor, tc.audience, testNow)
			ev, err := ParseEvent([]byte(raw))
			if err != nil {
				t.Fatal(err)
			}
			plan, err := Route(SubjectPrefix+tc.kind, ev, testNow, time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(plan.Notify, tc.notify) || !slices.Equal(plan.Sync, tc.sync) {
				t.Fatalf("notify=%+v sync=%v", plan.Notify, plan.Sync)
			}
			if plan.ConversationID != tc.conversationID || plan.EventID != testEventID || plan.NotificationEventID() != "messaging:"+testEventID {
				t.Fatalf("plan = %+v", plan)
			}
		})
	}
}

func TestRouteCanonicalizesEventID(t *testing.T) {
	raw := strings.Replace(body("message.created", "direct", 5, 1, member(2, addrBob, true), testNow),
		testEventID, strings.ToUpper(testEventID), 1)
	ev, err := ParseEvent([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	plan, err := Route("MESSAGING.message.created", ev, testNow, time.Minute)
	if err != nil || plan.EventID != testEventID {
		t.Fatalf("plan = %+v, %v", plan, err)
	}
}

func TestRoutePoolVoucherAdmission(t *testing.T) {
	conversationID := int64(0)
	push := true
	ev := Event{
		EventID: testEventID, Kind: eventPoolVoucherAdmitted,
		OccurredAt: testNow.Format(time.RFC3339), ConversationID: &conversationID,
		Audience: []Member{{UserID: 2, Address: addrBob, Push: &push}},
		Resource: &Resource{
			Kind: "pool", Address: addrAlice, Name: "Community Pool",
			VoucherAddress: addrAdmin, VoucherName: "Local Voucher",
		},
	}
	plan, err := Route(SubjectPrefix+eventPoolVoucherAdmitted, ev, testNow, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	want := []Delivery{{UserID: "2", Kind: "pool.voucher_admitted"}}
	if !slices.Equal(plan.Notify, want) || len(plan.Sync) != 0 || plan.Resource != ev.Resource {
		t.Fatalf("plan = %+v", plan)
	}

	ev.Resource.VoucherAddress = "not-an-address"
	if _, err := Route(SubjectPrefix+eventPoolVoucherAdmitted, ev, testNow, time.Minute); err == nil {
		t.Fatal("accepted invalid resource")
	}
}

func TestRouteSafeApprovalAlertsEverySignerIncludingActor(t *testing.T) {
	conversationID := int64(0)
	push := true
	ev := Event{
		EventID: testEventID, Kind: eventSafeApproved,
		OccurredAt: testNow.Format(time.RFC3339), ConversationID: &conversationID,
		Actor: &Party{UserID: 1, Address: addrAlice},
		Audience: []Member{
			{UserID: 1, Address: addrAlice, Push: &push},
			{UserID: 2, Address: addrBob, Push: &push},
		},
		Resources: []Resource{{Kind: "pool", Address: addrAdmin, Name: "Community Pool"}},
		SafeApproval: &SafeApproval{
			SafeAddress: addrAdmin, SafeTxHash: "0x" + strings.Repeat("a", 64),
			Stage: eventSafeApproved, Approvals: 2, ApprovalsRequired: 2,
			TransactionKind: "action", Action: "approve_voucher",
		},
	}
	plan, err := Route(SubjectPrefix+eventSafeApproved, ev, testNow, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	want := []Delivery{{UserID: "1", Kind: eventSafeApproved}, {UserID: "2", Kind: eventSafeApproved}}
	if !slices.Equal(plan.Notify, want) || plan.SafeApproval != ev.SafeApproval ||
		!slices.Equal(plan.Resources, ev.Resources) || plan.ActorAddress != addrAlice {
		t.Fatalf("plan = %+v", plan)
	}

	ev.SafeApproval.Stage = eventSafeConfirmed
	if _, err := Route(SubjectPrefix+eventSafeApproved, ev, testNow, time.Minute); err == nil {
		t.Fatal("accepted mismatched Safe approval stage")
	}
	ev.SafeApproval.Stage = eventSafeApproved
	ev.SafeApproval.SafeTxHash = "0x" + strings.Repeat("z", 64)
	if _, err := Route(SubjectPrefix+eventSafeApproved, ev, testNow, time.Minute); err == nil {
		t.Fatal("accepted non-hex Safe transaction hash")
	}
}

func TestRouteSafeRejectionAlertsEverySigner(t *testing.T) {
	conversationID := int64(0)
	push := true
	ev := Event{
		EventID: testEventID, Kind: eventSafeRejectionProposed,
		OccurredAt: testNow.Format(time.RFC3339), ConversationID: &conversationID,
		Actor:     &Party{UserID: 1, Address: addrAlice},
		Audience:  []Member{{UserID: 1, Address: addrAlice, Push: &push}, {UserID: 2, Address: addrBob, Push: &push}},
		Resources: []Resource{{Kind: "pool", Address: addrAdmin, Name: "Community Pool"}},
		SafeApproval: &SafeApproval{
			SafeAddress: addrAdmin, SafeTxHash: "0x" + strings.Repeat("b", 64),
			Stage: eventSafeRejectionProposed, Approvals: 1, ApprovalsRequired: 2,
			TransactionKind: "rejection", Action: "reject",
		},
	}
	plan, err := Route(SubjectPrefix+eventSafeRejectionProposed, ev, testNow, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	want := []Delivery{{UserID: "1", Kind: eventSafeRejectionProposed}, {UserID: "2", Kind: eventSafeRejectionProposed}}
	if !slices.Equal(plan.Notify, want) {
		t.Fatalf("notify = %+v", plan.Notify)
	}
}

func TestRouteRejectsMalformedEvents(t *testing.T) {
	valid := body("message.created", "direct", 5, 1, member(2, addrBob, true), testNow)
	tests := map[string]struct {
		subject string
		raw     string
	}{
		"subject mismatch":  {"MESSAGING.conversation.read", valid},
		"event id":          {"", strings.Replace(valid, testEventID, "not-a-uuid", 1)},
		"string id":         {"", strings.Replace(valid, `"conversationId": 5`, `"conversationId": "5"`, 1)},
		"fractional id":     {"", strings.Replace(valid, `"conversationId": 5`, `"conversationId": 5.5`, 1)},
		"negative id":       {"", strings.Replace(valid, `"conversationId": 5`, `"conversationId": -5`, 1)},
		"missing id":        {"", strings.Replace(valid, `"conversationId": 5,`, ``, 1)},
		"zero conversation": {"", strings.Replace(valid, `"conversationId": 5`, `"conversationId": 0`, 1)},
		"conversation kind": {"", strings.Replace(valid, `"conversationKind": "direct"`, `"conversationKind": "group"`, 1)},
		"missing kind":      {"", strings.Replace(valid, `"conversationKind": "direct"`, `"conversationKind": ""`, 1)},
		"message id":        {"", strings.Replace(valid, `"messageId": 7,`, ``, 1)},
		"future":            {"", body("message.created", "direct", 5, 1, member(2, addrBob, true), testNow.Add(time.Hour))},
		"time":              {"", strings.Replace(valid, testNow.Format(time.RFC3339), "yesterday", 1)},
		"actor":             {"", strings.Replace(valid, `"actor": {"userId": 1, "address": "`+addrAlice+`"},`, ``, 1)},
		"actor address":     {"", strings.Replace(valid, `"address": "`+addrAlice+`"`, `"address": "alice"`, 1)},
		"member push":       {"", body("message.created", "direct", 5, 1, `{"userId": 2, "address": "`+addrBob+`"}`, testNow)},
		"member id":         {"", body("message.created", "direct", 5, 1, member(0, addrBob, true), testNow)},
		"member address":    {"", body("message.created", "direct", 5, 1, member(2, "0x12", true), testNow)},
		"empty audience":    {"", body("message.created", "direct", 5, 1, ``, testNow)},
		"large audience":    {"", body("message.created", "direct", 5, 1, strings.Repeat(member(2, addrBob, true)+",", 16)+member(3, addrBob, true), testNow)},
		"trailing data":     {"", valid + "{}"},
		"not json":          {"", "nope"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			subject := tc.subject
			if subject == "" {
				subject = "MESSAGING.message.created"
			}
			ev, err := ParseEvent([]byte(tc.raw))
			if err != nil {
				return
			}
			if plan, err := Route(subject, ev, testNow, time.Minute); err == nil {
				t.Fatalf("accepted: %+v", plan)
			}
		})
	}
}

func member(id int64, address string, push bool) string {
	return fmt.Sprintf(`{"userId": %d, "address": %q, "push": %t}`, id, address, push)
}

func body(kind, conversation string, conversationID, actor int64, audience string, occurred time.Time) string {
	actorAddr := addrAlice
	if actor == 2 {
		actorAddr = addrBob
	}
	if actor == 9 {
		actorAddr = addrAdmin
	}
	return fmt.Sprintf(`{
		"eventId": %q,
		"kind": %q,
		"occurredAt": %q,
		"conversationId": %d,
		"conversationKind": %q,
		"messageId": 7,
		"actor": {"userId": %d, "address": %q},
		"audience": [%s]
	}`, testEventID, kind, occurred.Format(time.RFC3339), conversationID, conversation, actor, actorAddr, audience)
}
