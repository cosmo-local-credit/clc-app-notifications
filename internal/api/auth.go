package api

import (
	"net/http"
	"strings"
	"time"

	"github.com/cosmo-local-credit/clc-notifications/internal/authn"
	"github.com/cosmo-local-credit/clc-notifications/internal/core"
	"github.com/cosmo-local-credit/clc-notifications/pkg/api"
	"github.com/labstack/echo/v5"
)

func (a *API) session(c *echo.Context) (authn.Session, error) {
	cookie, err := c.Cookie(authn.CookieName)
	if err != nil || cookie.Value == "" {
		return authn.Session{}, fail(http.StatusUnauthorized, api.ErrJWTAuth, "session rejected")
	}
	session, err := authn.ParseSession(cookie.Value, a.publicKey, time.Now())
	if err != nil {
		return authn.Session{}, fail(http.StatusUnauthorized, api.ErrJWTAuth, "session rejected")
	}
	user, err := a.directory.ApprovedByID(c.Request().Context(), session.UserID)
	if err != nil {
		if core.IsPermanent(err) {
			return authn.Session{}, fail(http.StatusForbidden, api.ErrCodeForbidden, "user is not approved")
		}
		return authn.Session{}, mapErr(err)
	}
	canonical, err := authn.CanonicalAddress(user.Address)
	if err != nil || !authn.SameAddress(canonical, session.Address) || user.ID != session.UserID {
		return authn.Session{}, fail(http.StatusUnauthorized, api.ErrJWTAuth, "session rejected")
	}
	session.Address = canonical
	return session, nil
}

func (a *API) proof(c *echo.Context) ([]byte, error) {
	sum, err := authn.HashDeviceToken(c.Request().Header.Get(authn.DeviceTokenHeader))
	if err != nil {
		return nil, fail(http.StatusUnauthorized, api.ErrCodeProofRejected, "installation proof rejected")
	}
	return sum, nil
}

func bindJSON(c *echo.Context, dest any) error {
	media := strings.ToLower(c.Request().Header.Get("Content-Type"))
	if !strings.HasPrefix(media, "application/json") {
		return fail(http.StatusBadRequest, api.ErrCodeInvalidJSON, "content type must be application/json")
	}
	if err := echo.BindBody(c, dest); err != nil {
		return fail(http.StatusBadRequest, api.ErrCodeInvalidJSON, "invalid json")
	}
	return nil
}

func validDeviceID(id string) bool {
	if id == "" || len(id) > 128 {
		return false
	}
	for _, r := range id {
		if r < 0x20 || r == 0x7f {
			return false
		}
	}
	return true
}

func (a *API) write(c *echo.Context, status int, body any) error {
	c.Response().Header().Set("Cache-Control", "no-store")
	return c.JSON(status, body)
}
