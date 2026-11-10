package api

import (
	"net/http"
	"time"

	"github.com/cosmo-local-credit/clc-notifications/internal/authn"
	"github.com/cosmo-local-credit/clc-notifications/internal/policy"
	"github.com/cosmo-local-credit/clc-notifications/internal/push"
	"github.com/cosmo-local-credit/clc-notifications/internal/store"
	"github.com/cosmo-local-credit/clc-notifications/pkg/api"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/labstack/echo/v5"
)

type (
	subscriptionBody struct {
		Endpoint string `json:"endpoint"`
		Keys     struct {
			P256dh string `json:"p256dh"`
			Auth   string `json:"auth"`
		} `json:"keys"`
	}

	registerBody struct {
		DeviceID         string            `json:"deviceId"`
		CurrentWallet    string            `json:"currentWalletAddress"`
		PushSubscription *subscriptionBody `json:"pushSubscription"`
		VAPIDKeyVersion  string            `json:"vapidKeyVersion"`
		Kinds            []string          `json:"kinds"`
	}

	linkBody struct {
		DeviceID       string `json:"deviceId"`
		WalletAddress  string `json:"walletAddress"`
		RegistrationID string `json:"registrationId"`
	}

	disableBody struct {
		DeviceID       string `json:"deviceId"`
		RegistrationID string `json:"registrationId"`
	}

	refreshBody struct {
		DeviceID         string           `json:"deviceId"`
		RegistrationID   string           `json:"registrationId"`
		PushSubscription subscriptionBody `json:"pushSubscription"`
		VAPIDKeyVersion  string           `json:"vapidKeyVersion"`
		Kinds            []string         `json:"kinds"`
	}

	registerResponse struct {
		CanonicalLinkedWalletAddresses []string         `json:"canonicalLinkedWalletAddresses"`
		DeviceID                       string           `json:"deviceId"`
		InboxSyncCursor                string           `json:"inboxSyncCursor"`
		NotificationSettings           settingsResponse `json:"notificationSettings"`
		Status                         string           `json:"status"`
		SubscriptionStatus             string           `json:"subscriptionStatus"`
		RegistrationID                 string           `json:"registrationId"`
		UserID                         string           `json:"userId"`
		Generation                     int64            `json:"generation"`
	}

	settingsResponse struct {
		Enabled bool `json:"enabled"`
	}
)

func (a *API) register(c *echo.Context) error {
	if !a.limit.allow(clientIP(c, a.cfg.API.TrustProxy), time.Now()) {
		return fail(http.StatusTooManyRequests, api.ErrCodeLimitExceeded, "rate limit exceeded")
	}
	session, err := a.session(c)
	if err != nil {
		return err
	}
	var body registerBody
	if err := bindJSON(c, &body); err != nil {
		return err
	}
	if !validDeviceID(body.DeviceID) {
		return fail(http.StatusBadRequest, api.ErrCodeValidationFailed, "device id is invalid")
	}
	if body.CurrentWallet != "" && !authn.SameAddress(body.CurrentWallet, session.Address) {
		return fail(http.StatusBadRequest, api.ErrCodeValidationFailed, "wallet does not match the session")
	}
	hash, err := a.proof(c)
	if err != nil {
		return err
	}
	sub, err := a.subscription(body.PushSubscription, body.VAPIDKeyVersion)
	if err != nil {
		return err
	}
	kinds, err := declaredKinds(body.Kinds)
	if err != nil {
		return err
	}
	var reg store.Registration
	err = a.withTx(c.Request().Context(), func(tx pgx.Tx) error {
		var err error
		reg, err = a.pg.Register(c.Request().Context(), tx, store.RegisterInput{
			DeviceID:      body.DeviceID,
			TokenHash:     hash,
			UserID:        session.UserID,
			Wallet:        session.Address,
			Subscription:  sub,
			MaxPerUser:    a.cfg.Devices.MaxPerUser,
			AllowCreate:   true,
			ClearDisabled: true,
		})
		if err != nil {
			return mapErr(err)
		}
		_, err = a.pg.DeclareKinds(c.Request().Context(), tx, body.DeviceID, kinds)
		return mapErr(err)
	})
	if err != nil {
		return err
	}
	return a.writeRegistration(c, reg)
}

func (a *API) link(c *echo.Context) error {
	session, err := a.session(c)
	if err != nil {
		return err
	}
	hash, err := a.proof(c)
	if err != nil {
		return err
	}
	var body linkBody
	if err := bindJSON(c, &body); err != nil {
		return err
	}
	if !validDeviceID(body.DeviceID) {
		return fail(http.StatusBadRequest, api.ErrCodeValidationFailed, "device id is invalid")
	}
	if body.WalletAddress != "" && !authn.SameAddress(body.WalletAddress, session.Address) {
		return fail(http.StatusBadRequest, api.ErrCodeValidationFailed, "wallet does not match the session")
	}
	var reg store.Registration
	err = a.withTx(c.Request().Context(), func(tx pgx.Tx) error {
		var err error
		reg, err = a.pg.Register(c.Request().Context(), tx, store.RegisterInput{
			DeviceID:      body.DeviceID,
			TokenHash:     hash,
			UserID:        session.UserID,
			Wallet:        session.Address,
			MaxPerUser:    a.cfg.Devices.MaxPerUser,
			AllowCreate:   false,
			ClearDisabled: true,
		})
		return mapErr(err)
	})
	if err != nil {
		return err
	}
	return a.write(c, http.StatusOK, map[string]any{
		"linkedWalletAddresses": []string{reg.Wallet},
		"registrationId":        reg.RegistrationID,
		"generation":            reg.Generation,
		"userId":                reg.UserID,
	})
}

func (a *API) unlink(c *echo.Context) error {
	hash, err := a.proof(c)
	if err != nil {
		return err
	}
	var body linkBody
	if err := bindJSON(c, &body); err != nil {
		return err
	}
	if !validDeviceID(body.DeviceID) || uuid.Validate(body.RegistrationID) != nil {
		return fail(http.StatusBadRequest, api.ErrCodeValidationFailed, "device id and registration id are required")
	}
	err = a.withTx(c.Request().Context(), func(tx pgx.Tx) error {
		link, err := a.pg.Unlink(c.Request().Context(), tx, body.DeviceID, body.RegistrationID, hash)
		if err != nil {
			return mapErr(err)
		}
		if body.WalletAddress != "" && !authn.SameAddress(body.WalletAddress, link.Wallet) {
			return fail(http.StatusBadRequest, api.ErrCodeValidationFailed, "wallet does not match the registration")
		}
		return nil
	})
	if err != nil {
		return err
	}
	return a.write(c, http.StatusOK, map[string]any{"linkedWalletAddresses": []string{}})
}

func (a *API) disable(c *echo.Context) error {
	hash, err := a.proof(c)
	if err != nil {
		return err
	}
	var body disableBody
	if err := bindJSON(c, &body); err != nil {
		return err
	}
	if !validDeviceID(body.DeviceID) || uuid.Validate(body.RegistrationID) != nil {
		return fail(http.StatusBadRequest, api.ErrCodeValidationFailed, "device id and registration id are required")
	}
	err = a.withTx(c.Request().Context(), func(tx pgx.Tx) error {
		return mapErr(a.pg.Disable(c.Request().Context(), tx, body.DeviceID, body.RegistrationID, hash))
	})
	if err != nil {
		return err
	}
	return a.write(c, http.StatusOK, map[string]any{
		"deviceId":           body.DeviceID,
		"subscriptionStatus": "disabled",
	})
}

func (a *API) refresh(c *echo.Context) error {
	hash, err := a.proof(c)
	if err != nil {
		return err
	}
	var body refreshBody
	if err := bindJSON(c, &body); err != nil {
		return err
	}
	if !validDeviceID(body.DeviceID) || uuid.Validate(body.RegistrationID) != nil {
		return fail(http.StatusBadRequest, api.ErrCodeValidationFailed, "registration is required")
	}
	sub, err := a.subscription(&body.PushSubscription, body.VAPIDKeyVersion)
	if err != nil {
		return err
	}
	if sub == nil {
		return fail(http.StatusBadRequest, api.ErrCodeValidationFailed, "push subscription is required")
	}
	kinds, err := declaredKinds(body.Kinds)
	if err != nil {
		return err
	}
	var status string
	err = a.withTx(c.Request().Context(), func(tx pgx.Tx) error {
		var err error
		status, err = a.pg.RefreshSubscription(c.Request().Context(), tx, body.DeviceID, body.RegistrationID, hash, *sub)
		if err != nil {
			return mapErr(err)
		}
		_, err = a.pg.DeclareKinds(c.Request().Context(), tx, body.DeviceID, kinds)
		return mapErr(err)
	})
	if err != nil {
		return err
	}
	return a.write(c, http.StatusOK, map[string]any{
		"deviceId":           body.DeviceID,
		"registrationId":     body.RegistrationID,
		"subscriptionStatus": status,
	})
}

func (a *API) writeRegistration(c *echo.Context, reg store.Registration) error {
	cursor, err := authn.StartCursor(a.cfg.Cursor.Secret, a.cfg.API.Environment, reg.UserID, a.cfg.Inbox.FeedVersion, a.cfg.Inbox.CursorTTL, time.Now())
	if err != nil {
		return err
	}
	status := "active"
	if reg.Disabled {
		status = "disabled"
	}
	return a.write(c, http.StatusOK, registerResponse{
		CanonicalLinkedWalletAddresses: []string{reg.Wallet},
		DeviceID:                       reg.DeviceID,
		InboxSyncCursor:                cursor,
		NotificationSettings:           settingsResponse{Enabled: !reg.Disabled},
		Status:                         status,
		SubscriptionStatus:             reg.SubscriptionStatus,
		RegistrationID:                 reg.RegistrationID,
		UserID:                         reg.UserID,
		Generation:                     reg.Generation,
	})
}

func (a *API) subscription(body *subscriptionBody, version string) (*store.SubscriptionInput, error) {
	if body == nil || body.Endpoint == "" {
		return nil, nil
	}
	if version == "" {
		version = a.vapidVersion
	}
	if _, ok := a.keyVersions[version]; !ok {
		return nil, fail(http.StatusBadRequest, api.ErrCodeValidationFailed, "unknown vapid version")
	}
	if err := push.ValidateEndpoint(body.Endpoint, a.allowInsecure); err != nil {
		return nil, fail(http.StatusBadRequest, api.ErrCodeValidationFailed, "push endpoint is not allowed")
	}
	if err := push.ValidateKeys(body.Keys.P256dh, body.Keys.Auth); err != nil {
		return nil, fail(http.StatusBadRequest, api.ErrCodeValidationFailed, "push keys are invalid")
	}
	return &store.SubscriptionInput{
		Endpoint: body.Endpoint, P256dh: body.Keys.P256dh, Auth: body.Keys.Auth, VAPIDVersion: version,
	}, nil
}

// declaredKinds normalizes a request's kinds. Absent is the v1 set.
func declaredKinds(raw []string) ([]string, error) {
	kinds, err := policy.DeclaredKinds(raw)
	if err != nil {
		return nil, fail(http.StatusBadRequest, api.ErrCodeValidationFailed, "kinds are invalid")
	}
	return kinds, nil
}
