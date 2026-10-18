package api

import (
	"net/http"
	"time"

	"github.com/cosmo-local-credit/clc-notifications/internal/authn"
	"github.com/labstack/echo/v5"
)

func (a *API) realtimeToken(c *echo.Context) error {
	session, err := a.session(c)
	if err != nil {
		return err
	}
	issued, err := authn.IssueRealtimeToken(
		a.cfg.Centrifugo.HMACSecret,
		a.cfg.Centrifugo.Audience,
		session.UserID,
		session.ExpiresAt,
		time.Now(),
		a.cfg.Centrifugo.TokenTTL,
	)
	if err != nil {
		return fail(http.StatusUnauthorized, "E06", "session rejected")
	}
	return a.write(c, http.StatusOK, map[string]any{
		"token":         issued.Token,
		"expiresAt":     issued.ExpiresAt.Format(time.RFC3339),
		"userId":        session.UserID,
		"walletAddress": session.Address,
		"websocketUrl":  a.cfg.Centrifugo.WebsocketURL,
	})
}
