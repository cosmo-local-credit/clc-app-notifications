package store

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

type (
	// SubscriptionInput is one Web Push subscription for an installation.
	SubscriptionInput struct {
		Endpoint     string
		P256dh       string
		Auth         string
		VAPIDVersion string
	}

	// RegisterInput binds an installation to the session user.
	RegisterInput struct {
		DeviceID      string
		TokenHash     []byte
		UserID        string
		Wallet        string
		Subscription  *SubscriptionInput
		MaxPerUser    int
		AllowCreate   bool
		ClearDisabled bool
	}

	// Registration is the active link after a register or link call.
	Registration struct {
		RegistrationID     string
		DeviceID           string
		UserID             string
		Wallet             string
		Generation         int64
		SubscriptionStatus string
		PushEnabled        bool
		Disabled           bool
		Created            bool
	}

	// Link is one installation generation.
	Link struct {
		ID         string
		DeviceID   string
		UserID     string
		Wallet     string
		Generation int64
		Revoked    bool
	}
)

// Register creates or reuses the active link for the session user.
func (s *Store) Register(ctx context.Context, db DB, in RegisterInput) (Registration, error) {
	if err := s.lock(ctx, db, s.q.LockInstallation, in.DeviceID); err != nil {
		return Registration{}, err
	}
	if err := s.lock(ctx, db, s.q.LockUser, in.UserID); err != nil {
		return Registration{}, err
	}
	exists, err := s.ensureDevice(ctx, db, in.DeviceID, in.TokenHash, in.AllowCreate)
	if err != nil {
		return Registration{}, err
	}
	if !exists && !in.AllowCreate {
		return Registration{}, ErrProof
	}
	active, err := s.activeLink(ctx, db, in.DeviceID)
	if err != nil {
		return Registration{}, err
	}
	reg := Registration{DeviceID: in.DeviceID, UserID: in.UserID, Wallet: in.Wallet, PushEnabled: true}
	switch {
	case active != nil && active.UserID == in.UserID:
		reg.RegistrationID = active.ID
		reg.Generation = active.Generation
	case active != nil:
		if err := s.enforceLimit(ctx, db, in.UserID, in.MaxPerUser); err != nil {
			return Registration{}, err
		}
		if _, err := db.Exec(ctx, s.q.RevokeLink, active.ID); err != nil {
			return Registration{}, err
		}
		id, generation, err := s.insertLink(ctx, db, in)
		if err != nil {
			return Registration{}, err
		}
		reg.RegistrationID = id
		reg.Generation = generation
		reg.Created = true
	default:
		if err := s.enforceLimit(ctx, db, in.UserID, in.MaxPerUser); err != nil {
			return Registration{}, err
		}
		id, generation, err := s.insertLink(ctx, db, in)
		if err != nil {
			return Registration{}, err
		}
		reg.RegistrationID = id
		reg.Generation = generation
		reg.Created = true
	}
	if in.ClearDisabled {
		if _, err := db.Exec(ctx, s.q.ClearDeviceDisabled, in.DeviceID); err != nil {
			return Registration{}, err
		}
	}
	disabled, err := s.deviceDisabled(ctx, db, in.DeviceID)
	if err != nil {
		return Registration{}, err
	}
	reg.Disabled = disabled
	status, err := s.rotateSubscription(ctx, db, in.DeviceID, in.Subscription)
	if err != nil {
		return Registration{}, err
	}
	if disabled {
		status = "disabled"
	}
	reg.SubscriptionStatus = status
	return reg, nil
}

// RefreshSubscription replaces the push subscription for the active registration.
func (s *Store) RefreshSubscription(ctx context.Context, db DB, deviceID, registrationID string, hash []byte, sub SubscriptionInput) (string, error) {
	if err := s.lock(ctx, db, s.q.LockInstallation, deviceID); err != nil {
		return "", err
	}
	if err := s.requireProof(ctx, db, deviceID, hash); err != nil {
		return "", err
	}
	link, err := s.linkByID(ctx, db, registrationID)
	if err != nil {
		return "", err
	}
	if link.DeviceID != deviceID || link.Revoked {
		return "", ErrRevoked
	}
	disabled, err := s.deviceDisabled(ctx, db, deviceID)
	if err != nil {
		return "", err
	}
	if disabled {
		return "", ErrRevoked
	}
	return s.rotateSubscription(ctx, db, deviceID, &sub)
}

// Disable stops targeting when registrationID is the active link. An older generation is a no-op.
func (s *Store) Disable(ctx context.Context, db DB, deviceID, registrationID string, hash []byte) error {
	link, err := s.scopedLink(ctx, db, deviceID, registrationID, hash)
	if err != nil {
		return err
	}
	if link.Revoked {
		return nil
	}
	active, err := s.activeLink(ctx, db, deviceID)
	if err != nil {
		return err
	}
	if active == nil || active.ID != link.ID {
		return nil
	}
	_, err = db.Exec(ctx, s.q.DisableDevice, deviceID)
	return err
}

// Unlink revokes one registration. A revoked or older generation is a no-op.
func (s *Store) Unlink(ctx context.Context, db DB, deviceID, registrationID string, hash []byte) (Link, error) {
	link, err := s.scopedLink(ctx, db, deviceID, registrationID, hash)
	if err != nil {
		return Link{}, err
	}
	if !link.Revoked {
		if _, err := db.Exec(ctx, s.q.RevokeLink, link.ID); err != nil {
			return Link{}, err
		}
		link.Revoked = true
	}
	return link, nil
}

// ActiveLinkForDevice returns the current owner. ErrNotFound means there is none.
func (s *Store) ActiveLinkForDevice(ctx context.Context, db DB, deviceID string, hash []byte) (Link, error) {
	if err := s.requireProof(ctx, db, deviceID, hash); err != nil {
		return Link{}, err
	}
	link, err := s.activeLink(ctx, db, deviceID)
	if err != nil {
		return Link{}, err
	}
	if link == nil {
		return Link{}, ErrNotFound
	}
	return *link, nil
}

// LinkForProof returns the named registration when the installation token matches.
func (s *Store) LinkForProof(ctx context.Context, db DB, deviceID, registrationID string, hash []byte) (Link, error) {
	return s.scopedLink(ctx, db, deviceID, registrationID, hash)
}

func (s *Store) lock(ctx context.Context, db DB, sql, key string) error {
	_, err := db.Exec(ctx, sql, key)
	return err
}

func (s *Store) ensureDevice(ctx context.Context, db DB, deviceID string, hash []byte, allowCreate bool) (bool, error) {
	var stored []byte
	var enabled bool
	var disabled *time.Time
	err := db.QueryRow(ctx, s.q.SelectDevice, deviceID).Scan(&stored, &enabled, &disabled)
	if errors.Is(err, pgx.ErrNoRows) {
		if !allowCreate {
			return false, nil
		}
		if len(hash) != 32 {
			return false, ErrProof
		}
		_, err = db.Exec(ctx, s.q.InsertDevice, deviceID, hash)
		return err == nil, mapWrite(err)
	}
	if err != nil {
		return false, err
	}
	if subtle.ConstantTimeCompare(stored, hash) != 1 {
		return false, ErrProof
	}
	return true, nil
}

func (s *Store) requireProof(ctx context.Context, db DB, deviceID string, hash []byte) error {
	var stored []byte
	var enabled bool
	var disabled *time.Time
	err := db.QueryRow(ctx, s.q.SelectDevice, deviceID).Scan(&stored, &enabled, &disabled)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrProof
	}
	if err != nil {
		return err
	}
	if subtle.ConstantTimeCompare(stored, hash) != 1 {
		return ErrProof
	}
	return nil
}

func (s *Store) deviceDisabled(ctx context.Context, db DB, deviceID string) (bool, error) {
	var stored []byte
	var enabled bool
	var disabled *time.Time
	err := db.QueryRow(ctx, s.q.SelectDevice, deviceID).Scan(&stored, &enabled, &disabled)
	if err != nil {
		return false, err
	}
	return disabled != nil, nil
}

func (s *Store) activeLink(ctx context.Context, db DB, deviceID string) (*Link, error) {
	link := Link{DeviceID: deviceID}
	err := db.QueryRow(ctx, s.q.SelectActiveLink, deviceID).Scan(&link.ID, &link.UserID, &link.Wallet, &link.Generation)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &link, nil
}

func (s *Store) linkByID(ctx context.Context, db DB, id string) (Link, error) {
	var link Link
	err := db.QueryRow(ctx, s.q.SelectLink, id).Scan(
		&link.ID, &link.DeviceID, &link.UserID, &link.Wallet, &link.Generation, &link.Revoked,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return Link{}, ErrNotFound
	}
	return link, err
}

func (s *Store) scopedLink(ctx context.Context, db DB, deviceID, registrationID string, hash []byte) (Link, error) {
	if registrationID == "" {
		return Link{}, ErrRevoked
	}
	if err := s.lock(ctx, db, s.q.LockInstallation, deviceID); err != nil {
		return Link{}, err
	}
	if err := s.requireProof(ctx, db, deviceID, hash); err != nil {
		return Link{}, err
	}
	link, err := s.linkByID(ctx, db, registrationID)
	if err != nil {
		return Link{}, err
	}
	if link.DeviceID != deviceID {
		return Link{}, ErrNotFound
	}
	return link, nil
}

func (s *Store) enforceLimit(ctx context.Context, db DB, userID string, maxPerUser int) error {
	var count int
	if err := db.QueryRow(ctx, s.q.CountUserLinks, userID).Scan(&count); err != nil {
		return err
	}
	if maxPerUser > 0 && count >= maxPerUser {
		return ErrLimit
	}
	return nil
}

func (s *Store) insertLink(ctx context.Context, db DB, in RegisterInput) (string, int64, error) {
	var generation int64
	if err := db.QueryRow(ctx, s.q.MaxGeneration, in.DeviceID).Scan(&generation); err != nil {
		return "", 0, err
	}
	var id string
	var stored int64
	err := db.QueryRow(ctx, s.q.InsertLink, in.DeviceID, in.UserID, in.Wallet, generation+1).Scan(&id, &stored)
	return id, stored, mapWrite(err)
}

func (s *Store) rotateSubscription(ctx context.Context, db DB, deviceID string, sub *SubscriptionInput) (string, error) {
	if sub == nil {
		return s.currentSubscriptionStatus(ctx, db, deviceID)
	}
	var owner string
	err := db.QueryRow(ctx, s.q.ActiveEndpointOwner, sub.Endpoint).Scan(&owner)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return "", err
	}
	if err == nil && owner != deviceID {
		return "", ErrConflict
	}
	_, endpoint, keys, version, found, err := s.currentSubscription(ctx, db, deviceID)
	if err != nil {
		return "", err
	}
	if found && endpoint == sub.Endpoint && version == sub.VAPIDVersion && sameKeys(keys, sub.P256dh, sub.Auth) {
		return "active", nil
	}
	if _, err := db.Exec(ctx, s.q.DisableDeviceSubscriptions, deviceID); err != nil {
		return "", err
	}
	raw, err := json.Marshal(map[string]string{"p256dh": sub.P256dh, "auth": sub.Auth})
	if err != nil {
		return "", err
	}
	var id string
	// Text casts to jsonb. A byte slice is bytea.
	err = db.QueryRow(ctx, s.q.InsertSubscription, deviceID, sub.Endpoint, string(raw), sub.VAPIDVersion).Scan(&id)
	if err != nil {
		return "", mapWrite(err)
	}
	return "active", nil
}

func (s *Store) currentSubscriptionStatus(ctx context.Context, db DB, deviceID string) (string, error) {
	_, _, _, _, found, err := s.currentSubscription(ctx, db, deviceID)
	if err != nil || !found {
		return "none", err
	}
	return "active", nil
}

func (s *Store) currentSubscription(ctx context.Context, db DB, deviceID string) (id, endpoint string, keys json.RawMessage, version string, found bool, err error) {
	err = db.QueryRow(ctx, s.q.ActiveDeviceSubscription, deviceID).Scan(&id, &endpoint, &keys, &version)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", "", nil, "", false, nil
	}
	if err != nil {
		return "", "", nil, "", false, err
	}
	return id, endpoint, keys, version, true, nil
}

func sameKeys(raw json.RawMessage, p256dh, auth string) bool {
	var stored struct {
		P256dh string `json:"p256dh"`
		Auth   string `json:"auth"`
	}
	if err := json.Unmarshal(raw, &stored); err != nil {
		return false
	}
	return stored.P256dh == p256dh && stored.Auth == auth
}
