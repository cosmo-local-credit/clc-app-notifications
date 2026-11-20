// Package messaging consumes clc-core's MESSAGING stream. Members who get an
// alert become ordinary notifications; every other member gets a sync publication.
package messaging

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/cosmo-local-credit/clc-notifications/internal/authn"
	"github.com/cosmo-local-credit/clc-notifications/internal/policy"
	"github.com/google/uuid"
)

type (
	// Event is one clc-core messaging event. Ids are JSON numbers.
	Event struct {
		EventID          string        `json:"eventId"`
		Kind             string        `json:"kind"`
		OccurredAt       string        `json:"occurredAt"`
		ConversationID   *int64        `json:"conversationId"`
		ConversationKind string        `json:"conversationKind"`
		MessageID        *int64        `json:"messageId"`
		Actor            *Party        `json:"actor"`
		Audience         []Member      `json:"audience"`
		Resource         *Resource     `json:"resource"`
		Resources        []Resource    `json:"resources"`
		SafeApproval     *SafeApproval `json:"safeApproval"`
	}

	// Party is the user who caused the event. An admin can be the actor.
	Party struct {
		UserID  int64  `json:"userId"`
		Address string `json:"address"`
	}

	// Member is one user whose devices must refresh. Push asks for an alert.
	Member struct {
		UserID  int64  `json:"userId"`
		Address string `json:"address"`
		Push    *bool  `json:"push"`
	}

	// Plan is the routing decision for one valid event.
	Plan struct {
		EventID        string
		Kind           string
		ConversationID int64
		OccurredAt     time.Time
		ActorID        string
		Resource       *Resource
		Resources      []Resource
		SafeApproval   *SafeApproval
		ActorAddress   string
		Notify         []Delivery
		Sync           []string
	}

	// Delivery is one notification to store and fan out.
	Delivery struct {
		UserID string
		Kind   string
	}

	Resource struct {
		Kind           string `json:"kind"`
		Address        string `json:"address"`
		Name           string `json:"name"`
		VoucherAddress string `json:"voucherAddress"`
		VoucherName    string `json:"voucherName"`
	}

	SafeApproval struct {
		SafeAddress         string   `json:"safeAddress"`
		SafeTxHash          string   `json:"safeTxHash"`
		Stage               string   `json:"stage"`
		Approvals           int      `json:"approvals"`
		ApprovalsRequired   int      `json:"approvalsRequired"`
		Proposed            bool     `json:"proposed"`
		TransactionKind     string   `json:"transactionKind"`
		Action              string   `json:"action"`
		RejectsSafeTxHashes []string `json:"rejectsSafeTxHashes"`
	}
)

const (
	// SubjectPrefix is the stream's subject namespace. The kind follows it.
	SubjectPrefix = "MESSAGING."

	eventMessageCreated               = "message.created"
	eventConversationRequested        = "conversation.requested"
	eventConversationAccepted         = "conversation.accepted"
	eventConversationDeclined         = "conversation.declined"
	eventConversationRevoked          = "conversation.revoked"
	eventHelpdeskStatusChanged        = "helpdesk.status_changed"
	eventConversationRead             = "conversation.read"
	eventBlockChanged                 = "block.changed"
	eventPoolVoucherAdmitted          = "pool.voucher_admitted"
	eventSafeProposed                 = "safe.proposed"
	eventSafeConfirmed                = "safe.confirmed"
	eventSafeApproved                 = "safe.approved"
	eventSafeRejectionProposed        = "safe.rejection_proposed"
	eventSafeRejectionConfirmed       = "safe.rejection_confirmed"
	eventSafeRejectionApproved        = "safe.rejection_approved"
	conversationDirect                = "direct"
	conversationHelpdesk              = "helpdesk"
	maxAudience                       = 16
	maxKindLength                     = 64
	eventIDPrefix                     = "messaging:"
	noConversation              int64 = 0
)

// ParseEvent decodes one publication. A string id or a fractional id is malformed.
func ParseEvent(raw []byte) (Event, error) {
	var ev Event
	dec := json.NewDecoder(bytes.NewReader(raw))
	if err := dec.Decode(&ev); err != nil {
		return Event{}, fmt.Errorf("event json: %w", err)
	}
	if dec.More() {
		return Event{}, fmt.Errorf("event json: trailing data")
	}
	return ev, nil
}

// Route validates the event and splits its audience into notifications and sync
// publications. Malformed input returns an error and must not be retried.
func Route(subject string, ev Event, now time.Time, skew time.Duration) (Plan, error) {
	id, err := uuid.Parse(ev.EventID)
	if err != nil {
		return Plan{}, fmt.Errorf("event id")
	}
	if ev.Kind == "" || len(ev.Kind) > maxKindLength || strings.ContainsAny(ev.Kind, " *>") {
		return Plan{}, fmt.Errorf("kind")
	}
	if subject != SubjectPrefix+ev.Kind {
		return Plan{}, fmt.Errorf("subject %s does not match kind %s", subject, ev.Kind)
	}
	occurred, err := time.Parse(time.RFC3339Nano, ev.OccurredAt)
	if err != nil {
		return Plan{}, fmt.Errorf("occurredAt")
	}
	if !policy.WithinSkew(occurred, now, skew) {
		return Plan{}, fmt.Errorf("occurredAt is in the future")
	}
	if err := validateConversation(ev); err != nil {
		return Plan{}, err
	}
	if ev.Kind == eventMessageCreated && (ev.MessageID == nil || *ev.MessageID <= 0) {
		return Plan{}, fmt.Errorf("messageId")
	}
	if ev.Kind == eventPoolVoucherAdmitted {
		if ev.Resource == nil || ev.Resource.Kind != "pool" || !validAddress(ev.Resource.Address) ||
			!validAddress(ev.Resource.VoucherAddress) || strings.TrimSpace(ev.Resource.Name) == "" ||
			strings.TrimSpace(ev.Resource.VoucherName) == "" {
			return Plan{}, fmt.Errorf("resource")
		}
	} else if isSafeApprovalKind(ev.Kind) {
		if err := validateSafeApproval(ev); err != nil {
			return Plan{}, err
		}
	} else if ev.Actor == nil || ev.Actor.UserID <= 0 || !validAddress(ev.Actor.Address) {
		return Plan{}, fmt.Errorf("actor")
	}
	members, err := audience(ev.Audience)
	if err != nil {
		return Plan{}, err
	}
	plan := Plan{
		EventID:        id.String(),
		Kind:           ev.Kind,
		ConversationID: *ev.ConversationID,
		OccurredAt:     occurred.UTC(),
		Resource:       ev.Resource,
		Resources:      ev.Resources,
		SafeApproval:   ev.SafeApproval,
	}
	if ev.Actor != nil {
		plan.ActorID = strconv.FormatInt(ev.Actor.UserID, 10)
		plan.ActorAddress = ev.Actor.Address
	}
	for _, member := range members {
		userID := strconv.FormatInt(member.UserID, 10)
		if kind := notificationKind(ev, member); kind != "" {
			plan.Notify = append(plan.Notify, Delivery{UserID: userID, Kind: kind})
			continue
		}
		plan.Sync = append(plan.Sync, userID)
	}
	return plan, nil
}

func isSafeApprovalKind(kind string) bool {
	return kind == eventSafeProposed || kind == eventSafeConfirmed || kind == eventSafeApproved ||
		kind == eventSafeRejectionProposed || kind == eventSafeRejectionConfirmed || kind == eventSafeRejectionApproved
}

func validateSafeApproval(ev Event) error {
	if ev.Actor == nil || !validAddress(ev.Actor.Address) || ev.Actor.UserID < 0 || ev.SafeApproval == nil ||
		!validAddress(ev.SafeApproval.SafeAddress) || !validTransactionHash(ev.SafeApproval.SafeTxHash) ||
		ev.SafeApproval.Stage != ev.Kind || ev.SafeApproval.Approvals < 1 ||
		ev.SafeApproval.ApprovalsRequired < 1 ||
		(ev.SafeApproval.TransactionKind != "" && ev.SafeApproval.TransactionKind != "action" && ev.SafeApproval.TransactionKind != "rejection") ||
		len(ev.Resources) == 0 {
		return fmt.Errorf("safe approval")
	}
	for _, resource := range ev.Resources {
		if (resource.Kind != "pool" && resource.Kind != "voucher") || !validAddress(resource.Address) || strings.TrimSpace(resource.Name) == "" {
			return fmt.Errorf("safe approval resource")
		}
	}
	return nil
}

// NotificationEventID is the stored dedupe key. It is permanent per audience member.
func (p Plan) NotificationEventID() string {
	return eventIDPrefix + p.EventID
}

func validateConversation(ev Event) error {
	if ev.ConversationID == nil || *ev.ConversationID < 0 {
		return fmt.Errorf("conversationId")
	}
	id := *ev.ConversationID
	switch ev.ConversationKind {
	case conversationDirect, conversationHelpdesk:
	case "":
		if id != noConversation {
			return fmt.Errorf("conversationKind")
		}
	default:
		return fmt.Errorf("conversationKind")
	}
	if id == noConversation && !conversationOptional(ev.Kind) {
		return fmt.Errorf("conversationId is required for %s", ev.Kind)
	}
	return nil
}

// conversationOptional is true for the kinds clc-core may send without a
// conversation, and for kinds this build does not know.
func conversationOptional(kind string) bool {
	switch kind {
	case eventBlockChanged, eventConversationRead:
		return true
	case eventMessageCreated, eventConversationRequested, eventConversationAccepted,
		eventConversationDeclined, eventConversationRevoked, eventHelpdeskStatusChanged:
		return false
	default:
		return true
	}
}

// audience checks every member and merges repeats. A repeat that asks for push keeps it.
func audience(raw []Member) ([]Member, error) {
	if len(raw) == 0 || len(raw) > maxAudience {
		return nil, fmt.Errorf("audience size")
	}
	out := make([]Member, 0, len(raw))
	seen := map[int64]int{}
	for _, member := range raw {
		if member.UserID <= 0 || !validAddress(member.Address) || member.Push == nil {
			return nil, fmt.Errorf("audience member")
		}
		if i, ok := seen[member.UserID]; ok {
			if *member.Push {
				out[i].Push = member.Push
			}
			continue
		}
		seen[member.UserID] = len(out)
		out = append(out, member)
	}
	return out, nil
}

// notificationKind is the alert for one member, or "" for a sync publication.
// Nobody is alerted about their own action, and helpdesk alerts only a reply to the user.
func notificationKind(ev Event, member Member) string {
	if !*member.Push {
		return ""
	}
	if ev.Kind == eventPoolVoucherAdmitted {
		return policy.KindPoolVoucherAdmitted
	}
	if isSafeApprovalKind(ev.Kind) {
		return ev.Kind
	}
	if ev.Actor == nil || member.UserID == ev.Actor.UserID || *ev.ConversationID == noConversation {
		return ""
	}
	switch {
	case ev.Kind == eventMessageCreated && ev.ConversationKind == conversationDirect:
		return policy.KindMessageReceived
	case ev.Kind == eventMessageCreated && ev.ConversationKind == conversationHelpdesk:
		return policy.KindHelpdeskReply
	case ev.Kind == eventConversationRequested && ev.ConversationKind == conversationDirect:
		return policy.KindMessageRequest
	case ev.Kind == eventConversationAccepted && ev.ConversationKind == conversationDirect:
		return policy.KindMessageAccepted
	default:
		return ""
	}
}

func validAddress(raw string) bool {
	if !strings.HasPrefix(raw, "0x") {
		return false
	}
	_, err := authn.CanonicalAddress(raw)
	return err == nil
}

func validTransactionHash(raw string) bool {
	if len(raw) != 66 || !strings.HasPrefix(raw, "0x") {
		return false
	}
	_, err := hex.DecodeString(raw[2:])
	return err == nil
}
