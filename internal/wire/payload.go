// Package wire is the notification JSON shared by inbox sync and push.
package wire

import (
	"encoding/json"
	"time"
)

type (
	// EventData is the jsonb stored on a notification.
	EventData struct {
		TargetURL           string     `json:"targetUrl"`
		WalletAddressTarget string     `json:"walletAddressTarget"`
		VoucherID           string     `json:"voucherId,omitempty"`
		Amount              string     `json:"amount,omitempty"`
		Symbol              string     `json:"symbol,omitempty"`
		TxHash              string     `json:"txHash,omitempty"`
		From                string     `json:"from,omitempty"`
		ConversationID      string     `json:"conversationId,omitempty"`
		ActorAddress        string     `json:"actorAddress,omitempty"`
		ActorUsername       string     `json:"actorUsername,omitempty"`
		SafeAddress         string     `json:"safeAddress,omitempty"`
		SafeTxHash          string     `json:"safeTxHash,omitempty"`
		Resources           []Resource `json:"resources,omitempty"`
		Approvals           int        `json:"approvals,omitempty"`
		ApprovalsRequired   int        `json:"approvalsRequired,omitempty"`
		SafeAction          string     `json:"safeAction,omitempty"`
		TransactionKind     string     `json:"transactionKind,omitempty"`
	}

	Resource struct {
		Kind           string `json:"kind"`
		Address        string `json:"address"`
		Name           string `json:"name"`
		VoucherAddress string `json:"voucherAddress,omitempty"`
		VoucherName    string `json:"voucherName,omitempty"`
	}

	// Payload is the realtime and push body. Priority is omitted on purpose.
	Payload struct {
		NotificationID      string     `json:"notificationId"`
		Kind                string     `json:"kind"`
		Title               string     `json:"title"`
		Body                string     `json:"body"`
		CreatedAt           string     `json:"createdAt"`
		TargetURL           string     `json:"targetUrl"`
		WalletAddressTarget string     `json:"walletAddressTarget,omitempty"`
		Revision            int64      `json:"revision"`
		VoucherID           string     `json:"voucherId,omitempty"`
		ConversationID      string     `json:"conversationId,omitempty"`
		ActorAddress        string     `json:"actorAddress,omitempty"`
		ActorUsername       string     `json:"actorUsername,omitempty"`
		SafeAddress         string     `json:"safeAddress,omitempty"`
		SafeTxHash          string     `json:"safeTxHash,omitempty"`
		Resources           []Resource `json:"resources,omitempty"`
		Approvals           int        `json:"approvals,omitempty"`
		ApprovalsRequired   int        `json:"approvalsRequired,omitempty"`
		SafeAction          string     `json:"safeAction,omitempty"`
		TransactionKind     string     `json:"transactionKind,omitempty"`
		RegistrationID      string     `json:"registrationId,omitempty"`
		DeliveryExpiresAt   string     `json:"deliveryExpiresAt,omitempty"`
	}

	// SyncPublication tells a client to refetch a conversation. It is not a notification.
	SyncPublication struct {
		Type           string `json:"type"`
		ConversationID int64  `json:"conversationId"`
	}

	// Deletion is one removed inbox id at a revision.
	Deletion struct {
		NotificationID string `json:"notificationId"`
		Revision       int64  `json:"revision"`
	}

	// Message is one inbox row. SentAt is creation time when no provider has accepted.
	Message struct {
		Payload

		RecordID       string `json:"recordId"`
		Revision       int64  `json:"revision"`
		DeviceID       string `json:"deviceId"`
		SentAt         string `json:"sentAt"`
		ReceivedAt     string `json:"receivedAt,omitempty"`
		ShownAt        string `json:"shownAt,omitempty"`
		ClickedAt      string `json:"clickedAt,omitempty"`
		ReadAt         string `json:"readAt,omitempty"`
		HandledInAppAt string `json:"handledInAppAt,omitempty"`
		PushStatus     string `json:"pushStatus"`
		RegistrationID string `json:"registrationId,omitempty"`
	}
)

const (
	// SyncTypeMessaging marks a messaging sync publication.
	SyncTypeMessaging = "messaging"
)

// DecodeEventData reads the stored jsonb object.
func DecodeEventData(raw json.RawMessage) EventData {
	var data EventData
	if len(raw) == 0 {
		return data
	}
	_ = json.Unmarshal(raw, &data)
	return data
}

// RealtimePayload builds the Centrifugo publication.
func RealtimePayload(id, kind, title, body string, created time.Time, data EventData, revision int64) Payload {
	return Payload{
		NotificationID:      id,
		Kind:                kind,
		Title:               title,
		Body:                body,
		CreatedAt:           created.UTC().Format(time.RFC3339),
		TargetURL:           data.TargetURL,
		WalletAddressTarget: data.WalletAddressTarget,
		Revision:            revision,
		VoucherID:           data.VoucherID,
		ConversationID:      data.ConversationID,
		ActorAddress:        data.ActorAddress,
		ActorUsername:       data.ActorUsername,
		SafeAddress:         data.SafeAddress,
		SafeTxHash:          data.SafeTxHash,
		Resources:           data.Resources,
		Approvals:           data.Approvals,
		ApprovalsRequired:   data.ApprovalsRequired,
		SafeAction:          data.SafeAction,
		TransactionKind:     data.TransactionKind,
	}
}

// MessagingSync is the publication for an audience member who gets no notification.
// Conversation 0 means the change has no conversation, such as a block.
func MessagingSync(conversationID int64) SyncPublication {
	return SyncPublication{Type: SyncTypeMessaging, ConversationID: conversationID}
}

// PushPayload adds the captured registration and the fixed alert deadline.
func PushPayload(base Payload, registrationID string, expires time.Time) Payload {
	base.RegistrationID = registrationID
	base.DeliveryExpiresAt = expires.UTC().Format(time.RFC3339)
	return base
}

// FormatTime renders a nullable server timestamp.
func FormatTime(t *time.Time) string {
	if t == nil {
		return ""
	}
	return t.UTC().Format(time.RFC3339)
}
