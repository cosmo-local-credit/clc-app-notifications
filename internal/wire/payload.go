// Package wire is the notification JSON shared by inbox sync and push.
package wire

import (
	"encoding/json"
	"time"
)

type (
	// EventData is the jsonb stored on a notification.
	EventData struct {
		TargetURL           string `json:"targetUrl"`
		WalletAddressTarget string `json:"walletAddressTarget"`
		VoucherID           string `json:"voucherId,omitempty"`
		SwapID              string `json:"swapId,omitempty"`
		Amount              string `json:"amount,omitempty"`
		Symbol              string `json:"symbol,omitempty"`
		TxHash              string `json:"txHash,omitempty"`
		From                string `json:"from,omitempty"`
		TokenIn             string `json:"tokenIn,omitempty"`
		TokenOut            string `json:"tokenOut,omitempty"`
		AmountIn            string `json:"amountIn,omitempty"`
		AmountOut           string `json:"amountOut,omitempty"`
	}

	// Payload is the realtime and push body. Priority is omitted on purpose.
	Payload struct {
		NotificationID      string `json:"notificationId"`
		Kind                string `json:"kind"`
		Title               string `json:"title"`
		Body                string `json:"body"`
		CreatedAt           string `json:"createdAt"`
		TargetURL           string `json:"targetUrl"`
		WalletAddressTarget string `json:"walletAddressTarget,omitempty"`
		Revision            int64  `json:"revision"`
		VoucherID           string `json:"voucherId,omitempty"`
		SwapID              string `json:"swapId,omitempty"`
		RegistrationID      string `json:"registrationId,omitempty"`
		DeliveryExpiresAt   string `json:"deliveryExpiresAt,omitempty"`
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
		PushStatus     string `json:"pushStatus"`
		RegistrationID string `json:"registrationId,omitempty"`
	}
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
		SwapID:              data.SwapID,
	}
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
