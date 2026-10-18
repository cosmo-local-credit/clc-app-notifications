package store

import (
	"context"
	"time"
)

type (
	// ReceiptInput is one device report. Server time controls display suppression.
	ReceiptInput struct {
		NotificationID string
		RegistrationID string
		DeviceID       string
		TokenHash      []byte
		Received       bool
		Shown          bool
		Clicked        bool
		ClientReceived *time.Time
		ClientShown    *time.Time
		ClientClicked  *time.Time
	}

	// ReceiptResult is the committed ACK. FirstDisplay is the first shown or click.
	ReceiptResult struct {
		Accepted     bool
		FirstDisplay bool
		RunID        string
	}
)

// RecordReceipt upserts a device receipt and the first display or read transition.
func (s *Store) RecordReceipt(ctx context.Context, db DB, in ReceiptInput) (ReceiptResult, error) {
	link, err := s.scopedLink(ctx, db, in.DeviceID, in.RegistrationID, in.TokenHash)
	if err != nil {
		return ReceiptResult{}, err
	}
	if link.Revoked {
		return ReceiptResult{Accepted: true}, nil
	}
	userID, runID, displayed, read, err := s.lockNotification(ctx, db, in.NotificationID)
	if err != nil {
		return ReceiptResult{}, err
	}
	if userID != link.UserID {
		return ReceiptResult{}, ErrNotFound
	}
	now := time.Now().UTC()
	var receivedAt, shownAt, clickedAt *time.Time
	if in.Received {
		receivedAt = &now
	}
	if in.Shown || in.Clicked {
		shownAt = &now
	}
	if in.Clicked {
		clickedAt = &now
	}
	_, err = db.Exec(ctx, s.q.UpsertReceipt,
		in.NotificationID, link.ID, receivedAt, shownAt, clickedAt,
		in.ClientReceived, in.ClientShown, in.ClientClicked,
	)
	if err != nil {
		return ReceiptResult{}, err
	}
	first := (in.Shown || in.Clicked) && !displayed
	changed := first
	switch {
	case in.Clicked && !read:
		if _, err := db.Exec(ctx, s.q.MarkRead, in.NotificationID); err != nil {
			return ReceiptResult{}, err
		}
		changed = true
	case first:
		if _, err := db.Exec(ctx, s.q.MarkDisplayed, in.NotificationID); err != nil {
			return ReceiptResult{}, err
		}
	}
	if changed {
		if err := s.appendChange(ctx, db, userID, in.NotificationID, false); err != nil {
			return ReceiptResult{}, err
		}
	}
	return ReceiptResult{Accepted: true, FirstDisplay: first, RunID: runID}, nil
}
