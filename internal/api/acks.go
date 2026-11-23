package api

import (
	"net/http"
	"time"

	"github.com/cosmo-local-credit/clc-notifications/internal/authn"
	"github.com/cosmo-local-credit/clc-notifications/internal/store"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/labstack/echo/v5"
)

type (
	deliveryAckBody struct {
		DeviceID            string `json:"deviceId"`
		RegistrationID      string `json:"registrationId"`
		NotificationID      string `json:"notificationId"`
		ReceivedAt          string `json:"receivedAt"`
		ShownAt             string `json:"shownAt"`
		HandledInApp        bool   `json:"handledInApp"`
		WalletAddressTarget string `json:"walletAddressTarget"`
	}

	clickAckBody struct {
		DeviceID       string `json:"deviceId"`
		RegistrationID string `json:"registrationId"`
		NotificationID string `json:"notificationId"`
		Timestamp      string `json:"timestamp"`
	}
)

func (a *API) ackDelivery(c *echo.Context) error {
	var body deliveryAckBody
	if err := bindJSON(c, &body); err != nil {
		return err
	}
	received, err := parseClientTime(body.ReceivedAt)
	if err != nil {
		return err
	}
	shown, err := parseClientTime(body.ShownAt)
	if err != nil {
		return err
	}
	return a.ack(c, store.ReceiptInput{
		NotificationID: body.NotificationID,
		RegistrationID: body.RegistrationID,
		DeviceID:       body.DeviceID,
		Received:       true,
		Shown:          body.ShownAt != "",
		HandledInApp:   body.HandledInApp,
		ClientReceived: received,
		ClientShown:    shown,
	}, body.WalletAddressTarget)
}

func (a *API) ackClick(c *echo.Context) error {
	var body clickAckBody
	if err := bindJSON(c, &body); err != nil {
		return err
	}
	clicked, err := parseClientTime(body.Timestamp)
	if err != nil {
		return err
	}
	return a.ack(c, store.ReceiptInput{
		NotificationID: body.NotificationID,
		RegistrationID: body.RegistrationID,
		DeviceID:       body.DeviceID,
		Received:       true,
		Shown:          true,
		Clicked:        true,
		ClientClicked:  clicked,
	}, "")
}

func (a *API) ack(c *echo.Context, in store.ReceiptInput, wallet string) error {
	hash, err := a.proof(c)
	if err != nil {
		return err
	}
	if !validDeviceID(in.DeviceID) || uuid.Validate(in.NotificationID) != nil || uuid.Validate(in.RegistrationID) != nil {
		return fail(http.StatusBadRequest, "E04", "device, registration, or notification id is invalid")
	}
	in.TokenHash = hash
	err = a.withTx(c.Request().Context(), func(tx pgx.Tx) error {
		if wallet != "" {
			link, err := a.pg.LinkForProof(c.Request().Context(), tx, in.DeviceID, in.RegistrationID, hash)
			if err != nil {
				return mapErr(err)
			}
			if !authn.SameAddress(wallet, link.Wallet) {
				return fail(http.StatusBadRequest, "E04", "wallet does not match the registration")
			}
		}
		return mapErr(a.pg.RecordReceipt(c.Request().Context(), tx, in))
	})
	if err != nil {
		return err
	}
	return a.write(c, http.StatusOK, map[string]any{"accepted": true})
}

func parseClientTime(raw string) (*time.Time, error) {
	if raw == "" {
		return nil, nil
	}
	parsed, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return nil, fail(http.StatusBadRequest, "E04", "timestamp is invalid")
	}
	utc := parsed.UTC()
	return &utc, nil
}
