package store

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

type (
	// PushTarget is one eligible subscription captured before a completion transaction.
	PushTarget struct {
		SubscriptionID string
		LinkID         string
		Endpoint       string
		Keys           json.RawMessage
		VAPIDVersion   string
	}

	// PushSend is the state a push handler needs before it calls the provider.
	PushSend struct {
		ID                string
		NotificationID    string
		Status            string
		NotAfter          time.Time
		DeliveryExpiresAt time.Time
		UserID            string
		Kind              string
		Title             string
		Body              string
		Data              json.RawMessage
		CreatedAt         time.Time
		DisplayedAt       *time.Time
		HandledInAppAt    *time.Time
		DeviceID          string
		PushEnabled       bool
		DeviceDisabledAt  *time.Time
		LinkID            string
		LinkUserID        string
		Wallet            string
		TargetID          string
		LinkGeneration    int64
		LinkRevokedAt     *time.Time
		SubscriptionID    string
		Endpoint          string
		Keys              json.RawMessage
		VAPIDVersion      string
		SubDisabledAt     *time.Time
		KindDeclared      bool
	}
)

// InsertDelivery inserts one queued push row. inserted is false when the target already exists.
func (s *Store) InsertDelivery(ctx context.Context, db DB, notificationID, targetID, linkID string, notAfter time.Time) (string, bool, error) {
	var id string
	err := db.QueryRow(ctx, s.q.InsertDelivery, notificationID, "push", targetID, linkID, notAfter).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return id, true, nil
}

// SetDeliveryJob stores the independent River push job ID.
func (s *Store) SetDeliveryJob(ctx context.Context, db DB, id string, jobID int64) error {
	_, err := db.Exec(ctx, s.q.SetDeliveryJob, id, jobID)
	return err
}

// EligibleSubscriptions lists push targets for one approved user on installations that declared kind.
func (s *Store) EligibleSubscriptions(ctx context.Context, db DB, userID, kind string) ([]PushTarget, error) {
	rows, err := db.Query(ctx, s.q.EligibleSubscriptions, userID, kind)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []PushTarget
	for rows.Next() {
		var item PushTarget
		if err := rows.Scan(&item.SubscriptionID, &item.LinkID, &item.Endpoint, &item.Keys, &item.VAPIDVersion); err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, rows.Err()
}

// LoadPushSend reads one delivery and its current destination.
func (s *Store) LoadPushSend(ctx context.Context, db DB, id string) (PushSend, error) {
	var d PushSend
	var linkID, targetID, deviceID, linkUser, wallet, subID, endpoint, version *string
	var generation *int64
	var pushEnabled *bool
	var keys json.RawMessage
	err := db.QueryRow(ctx, s.q.LoadPushDelivery, id).Scan(
		&d.ID, &d.NotificationID, &d.Status, &d.NotAfter, &linkID, &targetID,
		&d.UserID, &d.Kind, &d.Title, &d.Body, &d.Data, &d.CreatedAt, &d.DisplayedAt, &d.HandledInAppAt, &d.DeliveryExpiresAt,
		&deviceID, &pushEnabled, &d.DeviceDisabledAt,
		&linkUser, &wallet, &generation, &d.LinkRevokedAt,
		&subID, &endpoint, &keys, &version, &d.SubDisabledAt, &d.KindDeclared,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return PushSend{}, ErrNotFound
	}
	if err != nil {
		return PushSend{}, err
	}
	d.LinkID = deref(linkID)
	d.TargetID = deref(targetID)
	d.DeviceID = deref(deviceID)
	d.LinkUserID = deref(linkUser)
	d.Wallet = deref(wallet)
	if generation != nil {
		d.LinkGeneration = *generation
	}
	d.SubscriptionID = deref(subID)
	d.Endpoint = deref(endpoint)
	d.VAPIDVersion = deref(version)
	d.Keys = keys
	if pushEnabled != nil {
		d.PushEnabled = *pushEnabled
	}
	return d, nil
}

// RecordDeliveryStatus updates a queued row. A later status is left unchanged.
func (s *Store) RecordDeliveryStatus(ctx context.Context, db DB, id, status string) error {
	return s.recordDeliveryChange(ctx, db, s.q.RecordDeliveryStatus, id, status)
}

// RecordAccepted marks a queued send accepted. The provider reference may be empty.
func (s *Store) RecordAccepted(ctx context.Context, db DB, id, providerRef string) error {
	return s.recordDeliveryChange(ctx, db, s.q.RecordDeliveryAccepted, id, providerRef)
}

func (s *Store) recordDeliveryChange(ctx context.Context, db DB, query, id, value string) error {
	var userID, notificationID string
	err := db.QueryRow(ctx, query, id, value).Scan(&userID, &notificationID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	return s.appendChange(ctx, db, userID, notificationID, false)
}

// ReconcileDeliveries records terminal jobs before River removes their execution history.
func (s *Store) ReconcileDeliveries(ctx context.Context, db DB) error {
	rows, err := db.Query(ctx, s.q.ReconcileDeliveries)
	if err != nil {
		return err
	}
	defer rows.Close()
	changes := [][2]string{}
	for rows.Next() {
		var userID, notificationID string
		if err := rows.Scan(&userID, &notificationID); err != nil {
			return err
		}
		changes = append(changes, [2]string{userID, notificationID})
	}
	if err := rows.Err(); err != nil {
		return err
	}
	rows.Close()
	for _, change := range changes {
		if err := s.appendChange(ctx, db, change[0], change[1], false); err != nil {
			return err
		}
	}
	return nil
}

// DisableSubscription retires one subscription version after a 404 or 410.
func (s *Store) DisableSubscription(ctx context.Context, db DB, id string) error {
	_, err := db.Exec(ctx, s.q.DisableSubscription, id)
	return err
}

// StopStatus reports a terminal outcome that must not call the provider.
func (d PushSend) StopStatus(now time.Time) (string, bool) {
	switch d.Status {
	case "accepted", "unreachable", "suppressed", "expired", "failed", "cancelled":
		return d.Status, true
	}
	if !now.Before(d.NotAfter) || !now.Before(d.DeliveryExpiresAt) {
		return "expired", true
	}
	if d.DisplayedAt != nil || d.HandledInAppAt != nil || d.DeviceID == "" || d.SubscriptionID == "" || d.LinkUserID == "" {
		return "suppressed", true
	}
	if d.DeviceDisabledAt != nil || !d.PushEnabled || d.LinkRevokedAt != nil || d.LinkUserID != d.UserID || d.SubDisabledAt != nil || !d.KindDeclared {
		return "suppressed", true
	}
	return "", false
}

func deref(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}
