package store

import (
	"errors"

	"github.com/jackc/pgx/v5/pgconn"
)

var (
	// ErrNotFound is a missing row the caller asked for by id.
	ErrNotFound = errors.New("not found")
	// ErrProof is an installation token that does not match the device.
	ErrProof = errors.New("installation proof rejected")
	// ErrConflict is a push endpoint owned by another installation.
	ErrConflict = errors.New("push endpoint conflict")
	// ErrLimit is the per-user active installation cap.
	ErrLimit = errors.New("device limit")
	// ErrRevoked is an operation that cannot change a revoked or disabled registration.
	ErrRevoked = errors.New("registration is not active")
)

func mapWrite(err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" {
		return ErrConflict
	}
	return err
}
