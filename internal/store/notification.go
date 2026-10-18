package store

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

type (
	// Notification is one inbox row.
	Notification struct {
		ID                string
		EventID           string
		UserID            string
		Kind              string
		Severity          string
		Title             string
		Body              string
		Data              json.RawMessage
		RunID             string
		Displayed         bool
		Read              bool
		DisplayedAt       *time.Time
		ReadAt            *time.Time
		DeliveryExpiresAt time.Time
		CreatedAt         time.Time
	}
)

// InsertNotification inserts one row and its sync change. A duplicate or tombstone returns created false.
func (s *Store) InsertNotification(ctx context.Context, db DB, n Notification) (string, bool, error) {
	data := n.Data
	if len(data) == 0 {
		data = json.RawMessage(`{}`)
	}
	var id string
	// Text casts to jsonb. A byte slice is bytea.
	err := db.QueryRow(ctx, s.q.InsertNotification,
		n.EventID, n.UserID, n.Kind, n.Severity, n.Title, n.Body, string(data), n.DeliveryExpiresAt,
	).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	if err := s.appendChange(ctx, db, n.UserID, id, false); err != nil {
		return "", false, err
	}
	return id, true, nil
}

// SetNotificationRun stores the Cyclone run id on the notification.
func (s *Store) SetNotificationRun(ctx context.Context, db DB, id, runID string) error {
	_, err := db.Exec(ctx, s.q.SetNotificationRun, id, runID)
	return err
}

// LoadNotification reads one notification. ErrNotFound means the id is absent.
func (s *Store) LoadNotification(ctx context.Context, db DB, id string) (Notification, error) {
	var n Notification
	var runID *string
	err := db.QueryRow(ctx, s.q.LoadNotificationView, id).Scan(
		&n.ID, &n.UserID, &n.Kind, &n.Severity, &n.Title, &n.Body, &n.Data, &runID,
		&n.DisplayedAt, &n.ReadAt, &n.DeliveryExpiresAt, &n.CreatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return Notification{}, ErrNotFound
	}
	if err != nil {
		return Notification{}, err
	}
	if runID != nil {
		n.RunID = *runID
	}
	n.Displayed = n.DisplayedAt != nil
	n.Read = n.ReadAt != nil
	return n, nil
}

// LockNotificationState locks the row and reports whether it was displayed.
func (s *Store) LockNotificationState(ctx context.Context, db DB, id string) (bool, error) {
	_, _, displayed, _, err := s.lockNotification(ctx, db, id)
	return displayed, err
}

// LatestRevision is the newest sync revision for one notification. Zero means none.
func (s *Store) LatestRevision(ctx context.Context, db DB, userID, notificationID string) (int64, error) {
	var revision int64
	err := db.QueryRow(ctx, s.q.LatestChange, userID, notificationID).Scan(&revision)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}
	return revision, err
}

func (s *Store) lockNotification(ctx context.Context, db DB, id string) (userID, runID string, displayed, read bool, err error) {
	var storedRun *string
	err = db.QueryRow(ctx, s.q.LockNotification, id).Scan(&userID, &storedRun, &displayed, &read)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", "", false, false, ErrNotFound
	}
	if err != nil {
		return "", "", false, false, err
	}
	if storedRun != nil {
		runID = *storedRun
	}
	return userID, runID, displayed, read, nil
}

func (s *Store) appendChange(ctx context.Context, db DB, userID, notificationID string, deleted bool) error {
	var revision int64
	if err := db.QueryRow(ctx, s.q.BumpRevision, userID).Scan(&revision); err != nil {
		return err
	}
	_, err := db.Exec(ctx, s.q.InsertChange, userID, revision, notificationID, deleted)
	return err
}
