package store

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sort"
	"time"

	"github.com/cosmo-local-credit/clc-notifications/internal/wire"
	"github.com/jackc/pgx/v5"
)

type (
	// InboxQuery selects one sync page inside a snapshot watermark.
	// Kinds is the installation's declared set. Nil returns every kind.
	InboxQuery struct {
		UserID    string
		DeviceID  string
		LinkID    string
		After     int64
		Watermark int64
		Limit     int
		Kinds     []string
	}

	// InboxPage is one coalesced sync page. LastRevision is the last raw row included.
	InboxPage struct {
		Messages     []wire.Message
		Deletions    []wire.Deletion
		DeletedIDs   []string
		HasMore      bool
		LastRevision int64
	}

	changeRow struct {
		Revision       int64
		NotificationID string
		Deleted        bool
	}

	noteRow struct {
		ID             string
		UserID         string
		Kind           string
		Title          string
		Body           string
		Data           json.RawMessage
		ReadAt         *time.Time
		HandledInAppAt *time.Time
		CreatedAt      time.Time
	}

	receiptRow struct {
		ReceivedAt *time.Time
		ShownAt    *time.Time
		ClickedAt  *time.Time
	}

	deliveryRow struct {
		Status     string
		AcceptedAt *time.Time
	}
)

// SyncHead returns the user's current revision. Zero means the feed is empty.
func (s *Store) SyncHead(ctx context.Context, db DB, userID string) (int64, error) {
	var revision int64
	err := db.QueryRow(ctx, s.q.SyncHead, userID).Scan(&revision)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}
	return revision, err
}

// InboxPage returns the changes after a cursor, coalesced to the latest revision in the page.
func (s *Store) InboxPage(ctx context.Context, db DB, q InboxQuery) (InboxPage, error) {
	limit := max(q.Limit, 1)
	rows, err := db.Query(ctx, s.q.ChangesAfter, q.UserID, q.After, q.Watermark, limit+1)
	if err != nil {
		return InboxPage{}, err
	}
	defer rows.Close()
	var raw []changeRow
	for rows.Next() {
		var row changeRow
		if err := rows.Scan(&row.Revision, &row.NotificationID, &row.Deleted); err != nil {
			return InboxPage{}, err
		}
		raw = append(raw, row)
	}
	if err := rows.Err(); err != nil {
		return InboxPage{}, err
	}
	page := InboxPage{Messages: []wire.Message{}, Deletions: []wire.Deletion{}, DeletedIDs: []string{}}
	if len(raw) == 0 {
		return page, nil
	}
	if len(raw) > limit {
		page.HasMore = true
		raw = raw[:limit]
	}
	page.LastRevision = raw[len(raw)-1].Revision
	coalesced := coalesce(raw)
	liveIDs := make([]string, 0, len(coalesced))
	for _, row := range coalesced {
		if !row.Deleted {
			liveIDs = append(liveIDs, row.NotificationID)
		}
	}
	notes, err := s.notesByID(ctx, db, liveIDs)
	if err != nil {
		return InboxPage{}, err
	}
	receipts, err := s.receiptsByID(ctx, db, q.LinkID, liveIDs)
	if err != nil {
		return InboxPage{}, err
	}
	deliveries, err := s.deliveriesByID(ctx, db, liveIDs)
	if err != nil {
		return InboxPage{}, err
	}
	for _, row := range coalesced {
		note, ok := notes[row.NotificationID]
		if ok && !row.Deleted && q.Kinds != nil && !slices.Contains(q.Kinds, note.Kind) {
			// The installation cannot parse this kind. A later growth resets its feed.
			continue
		}
		if row.Deleted || !ok {
			page.Deletions = append(page.Deletions, wire.Deletion{NotificationID: row.NotificationID, Revision: row.Revision})
			page.DeletedIDs = append(page.DeletedIDs, row.NotificationID)
			continue
		}
		page.Messages = append(page.Messages, messageFor(q.DeviceID, q.LinkID, row.Revision, note, receipts[row.NotificationID], deliveries[row.NotificationID]))
	}
	return page, nil
}

func coalesce(raw []changeRow) []changeRow {
	latest := make(map[string]changeRow, len(raw))
	for _, row := range raw {
		latest[row.NotificationID] = row
	}
	out := make([]changeRow, 0, len(latest))
	for _, row := range latest {
		out = append(out, row)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Revision < out[j].Revision })
	return out
}

func (s *Store) notesByID(ctx context.Context, db DB, ids []string) (map[string]noteRow, error) {
	out := map[string]noteRow{}
	if len(ids) == 0 {
		return out, nil
	}
	rows, err := db.Query(ctx, s.q.NotificationsByIDs, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var row noteRow
		if err := rows.Scan(&row.ID, &row.UserID, &row.Kind, &row.Title, &row.Body, &row.Data, &row.ReadAt, &row.HandledInAppAt, &row.CreatedAt); err != nil {
			return nil, err
		}
		out[row.ID] = row
	}
	return out, rows.Err()
}

func (s *Store) receiptsByID(ctx context.Context, db DB, linkID string, ids []string) (map[string]receiptRow, error) {
	out := map[string]receiptRow{}
	if len(ids) == 0 || linkID == "" {
		return out, nil
	}
	rows, err := db.Query(ctx, s.q.ReceiptsForLink, linkID, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var row receiptRow
		if err := rows.Scan(&id, &row.ReceivedAt, &row.ShownAt, &row.ClickedAt); err != nil {
			return nil, err
		}
		out[id] = row
	}
	return out, rows.Err()
}

func (s *Store) deliveriesByID(ctx context.Context, db DB, ids []string) (map[string][]deliveryRow, error) {
	out := map[string][]deliveryRow{}
	if len(ids) == 0 {
		return out, nil
	}
	rows, err := db.Query(ctx, s.q.DeliverySummaries, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var row deliveryRow
		if err := rows.Scan(&id, &row.Status, &row.AcceptedAt); err != nil {
			return nil, err
		}
		out[id] = append(out[id], row)
	}
	return out, rows.Err()
}

func messageFor(deviceID, linkID string, revision int64, note noteRow, receipt receiptRow, deliveries []deliveryRow) wire.Message {
	data := wire.DecodeEventData(note.Data)
	payload := wire.RealtimePayload(note.ID, note.Kind, note.Title, note.Body, note.CreatedAt, data, revision)
	status, sentAt := pushView(deliveries, note.CreatedAt)
	return wire.Message{
		RecordID:       note.ID,
		Revision:       revision,
		DeviceID:       deviceID,
		SentAt:         sentAt,
		ReceivedAt:     wire.FormatTime(receipt.ReceivedAt),
		ShownAt:        wire.FormatTime(receipt.ShownAt),
		ClickedAt:      wire.FormatTime(receipt.ClickedAt),
		ReadAt:         wire.FormatTime(note.ReadAt),
		HandledInAppAt: wire.FormatTime(note.HandledInAppAt),
		PushStatus:     status,
		RegistrationID: linkID,
		Payload:        payload,
	}
}

func pushView(rows []deliveryRow, created time.Time) (string, string) {
	sentAt := created.UTC().Format(time.RFC3339)
	if len(rows) == 0 {
		return "not_attempted", sentAt
	}
	var earliest *time.Time
	queued := false
	unreachable := true
	var fallback string
	for _, row := range rows {
		if row.Status != "unreachable" {
			unreachable = false
		}
		if row.Status == "queued" {
			queued = true
		}
		if fallback == "" {
			fallback = row.Status
		}
		if row.Status == "accepted" && row.AcceptedAt != nil && (earliest == nil || row.AcceptedAt.Before(*earliest)) {
			stamp := row.AcceptedAt.UTC()
			earliest = &stamp
		}
	}
	if earliest != nil {
		return "sent", earliest.Format(time.RFC3339)
	}
	if queued {
		return "queued", sentAt
	}
	if unreachable {
		return "unreachable", sentAt
	}
	if fallback == "" {
		fallback = "queued"
	}
	return fallback, sentAt
}
