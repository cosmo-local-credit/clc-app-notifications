// Package api is the HTTP envelope for clc-notifications.
package api

type (
	// OKResponse is a successful call that does not use the notification wire contract.
	OKResponse struct {
		Ok          bool           `json:"ok"`
		Description string         `json:"description"`
		Result      map[string]any `json:"result"`
	}

	// ErrResponse is a failed call. Code is the stable E-number.
	// Error repeats Description for the current notification client.
	ErrResponse struct {
		Ok          bool   `json:"ok"`
		Description string `json:"description"`
		ErrCode     string `json:"code"`
		Error       string `json:"error,omitempty"`
	}
)

const (
	// ErrCodeInternalServerError is an unexpected server failure.
	ErrCodeInternalServerError = "E01"
	// ErrCodeInvalidJSON is a body that is not the expected JSON.
	ErrCodeInvalidJSON = "E02"
	// ErrCodeNotFound is a missing notification, device, or registration.
	ErrCodeNotFound = "E03"
	// ErrCodeValidationFailed is a request the server will not accept.
	ErrCodeValidationFailed = "E04"
	// ErrCodeMethodNotAllowed is an unsupported method.
	ErrCodeMethodNotAllowed = "E05"
	// ErrJWTAuth is a missing or rejected session cookie.
	ErrJWTAuth = "E06"
	// ErrCodePayloadTooLarge is a body over the configured limit.
	ErrCodePayloadTooLarge = "E08"
	// ErrCodeRequestTimeout is a request that exceeded its deadline.
	ErrCodeRequestTimeout = "E09"
	// ErrCodeForbidden is a caller who is not allowed to perform the action.
	ErrCodeForbidden = "E10"
	// ErrCodeLimitExceeded is an enrollment or device cap.
	ErrCodeLimitExceeded = "E11"
	// ErrCodeConflict is an endpoint already owned by another installation.
	ErrCodeConflict = "E16"
	// ErrCodeUnavailable is a temporary identity lookup failure.
	ErrCodeUnavailable = "E20"
	// ErrCodeCursorRejected is a sync cursor for another user or environment.
	ErrCodeCursorRejected = "E21"
	// ErrCodeProofRejected is a missing or wrong installation token.
	ErrCodeProofRejected = "E22"
)
