package api

import (
	"context"
	"errors"
	"net/http"

	"github.com/cosmo-local-credit/clc-notifications/internal/authn"
	"github.com/cosmo-local-credit/clc-notifications/internal/core"
	"github.com/cosmo-local-credit/clc-notifications/internal/store"
	"github.com/cosmo-local-credit/clc-notifications/pkg/api"
	"github.com/labstack/echo/v5"
)

type (
	httpError struct {
		status      int
		code        string
		description string
	}
)

func (e *httpError) Error() string {
	if e == nil {
		return ""
	}
	return e.description
}

func (e *httpError) StatusCode() int {
	if e == nil {
		return 0
	}
	return e.status
}

func fail(status int, code, description string) error {
	return &httpError{status: status, code: code, description: description}
}

func mapErr(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, store.ErrProof):
		return fail(http.StatusUnauthorized, api.ErrCodeProofRejected, "installation proof rejected")
	case errors.Is(err, store.ErrConflict):
		return fail(http.StatusConflict, api.ErrCodeConflict, "push endpoint is already registered")
	case errors.Is(err, store.ErrLimit):
		return fail(http.StatusTooManyRequests, api.ErrCodeLimitExceeded, "device limit reached")
	case errors.Is(err, store.ErrNotFound):
		return fail(http.StatusNotFound, api.ErrCodeNotFound, "not found")
	case errors.Is(err, store.ErrRevoked):
		return fail(http.StatusConflict, api.ErrCodeConflict, "registration is not active")
	case errors.Is(err, core.ErrUnavailable):
		return fail(http.StatusServiceUnavailable, api.ErrCodeUnavailable, "identity lookup unavailable")
	case errors.Is(err, core.ErrNotApproved), errors.Is(err, core.ErrNotFound):
		return fail(http.StatusForbidden, api.ErrCodeForbidden, "user is not approved")
	case errors.Is(err, authn.ErrCursorRejected):
		return fail(http.StatusBadRequest, api.ErrCodeCursorRejected, "cursor rejected")
	default:
		return err
	}
}

func (a *API) onError(c *echo.Context, err error) {
	if resp, ok := c.Response().(*echo.Response); ok && resp.Committed {
		return
	}
	status := http.StatusInternalServerError
	code := api.ErrCodeInternalServerError
	description := "internal error"
	var failure *httpError
	switch {
	case errors.As(err, &failure):
		status = failure.status
		code = failure.code
		description = failure.description
	case errors.Is(err, context.DeadlineExceeded):
		status = http.StatusRequestTimeout
		code = api.ErrCodeRequestTimeout
		description = "request timeout"
	default:
		if coded := echo.StatusCode(err); coded != 0 {
			status = coded
			code, description = codeForStatus(coded)
		} else {
			a.lo.Error("request failed", "error", err, "path", c.Request().URL.Path)
		}
	}
	_ = a.write(c, status, api.ErrResponse{
		Ok: false, Description: description, ErrCode: code, Error: description,
	})
}

func codeForStatus(status int) (string, string) {
	switch status {
	case http.StatusBadRequest:
		return api.ErrCodeValidationFailed, "request rejected"
	case http.StatusUnauthorized:
		return api.ErrJWTAuth, "session rejected"
	case http.StatusForbidden:
		return api.ErrCodeForbidden, "forbidden"
	case http.StatusNotFound:
		return api.ErrCodeNotFound, "not found"
	case http.StatusMethodNotAllowed:
		return api.ErrCodeMethodNotAllowed, "method not allowed"
	case http.StatusRequestTimeout:
		return api.ErrCodeRequestTimeout, "request timeout"
	case http.StatusRequestEntityTooLarge:
		return api.ErrCodePayloadTooLarge, "payload too large"
	case http.StatusTooManyRequests:
		return api.ErrCodeLimitExceeded, "rate limit exceeded"
	case http.StatusServiceUnavailable:
		return api.ErrCodeUnavailable, "unavailable"
	default:
		return api.ErrCodeInternalServerError, "internal error"
	}
}
