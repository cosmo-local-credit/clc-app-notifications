package store

import (
	"context"
	"errors"
	"slices"

	"github.com/jackc/pgx/v5"
)

type (
	// DeviceKinds is an installation's declared kinds. Epoch advances when the set grows.
	DeviceKinds struct {
		Kinds []string
		Epoch int64
	}
)

// DeclareKinds stores the kinds an installation can parse. kinds must be normalized.
// A set that gains a kind advances the epoch, so the next sync is a reset.
func (s *Store) DeclareKinds(ctx context.Context, db DB, deviceID string, kinds []string) (DeviceKinds, error) {
	var current DeviceKinds
	err := db.QueryRow(ctx, s.q.SelectDeviceKinds, deviceID).Scan(&current.Kinds, &current.Epoch)
	if errors.Is(err, pgx.ErrNoRows) {
		return DeviceKinds{}, ErrNotFound
	}
	if err != nil {
		return DeviceKinds{}, err
	}
	if sameKinds(current.Kinds, kinds) {
		return current, nil
	}
	next := DeviceKinds{Kinds: slices.Clone(kinds), Epoch: current.Epoch}
	if grows(current.Kinds, kinds) {
		next.Epoch++
	}
	if _, err := db.Exec(ctx, s.q.UpdateDeviceKinds, deviceID, next.Kinds, next.Epoch); err != nil {
		return DeviceKinds{}, err
	}
	return next, nil
}

func sameKinds(a, b []string) bool {
	return len(a) == len(b) && !grows(a, b)
}

func grows(current, declared []string) bool {
	for _, kind := range declared {
		if !slices.Contains(current, kind) {
			return true
		}
	}
	return false
}
