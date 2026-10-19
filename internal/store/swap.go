package store

import (
	"context"
	"strings"
	"time"
)

// RecordSwap inserts one pool swap. A replay inserts nothing.
func (s *Store) RecordSwap(ctx context.Context, db DB, txHash, pool, initiator string) error {
	_, err := db.Exec(ctx, s.q.InsertPoolSwap, lowerHex(txHash), lowerHex(pool), lowerHex(initiator))
	return err
}

// SwapInitiators returns the initiators recorded for one pool transaction.
func (s *Store) SwapInitiators(ctx context.Context, db DB, txHash, pool string) ([]string, error) {
	rows, err := db.Query(ctx, s.q.SwapInitiators, lowerHex(txHash), lowerHex(pool))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var initiator string
		if err := rows.Scan(&initiator); err != nil {
			return nil, err
		}
		out = append(out, initiator)
	}
	return out, rows.Err()
}

// DeleteSwapsBefore removes pool swaps older than the cutoff.
func (s *Store) DeleteSwapsBefore(ctx context.Context, db DB, cutoff time.Time) error {
	_, err := db.Exec(ctx, s.q.DeleteOldSwaps, cutoff)
	return err
}

func lowerHex(raw string) string {
	return strings.ToLower(strings.TrimSpace(raw))
}
