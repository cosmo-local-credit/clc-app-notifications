// Package centrifugo publishes to one Centrifugo server.
package centrifugo

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

type (
	// Client calls the Centrifugo HTTP API.
	Client struct {
		base   string
		apiKey string
		http   *http.Client
	}

	// APIError is an error object returned by Centrifugo, including on HTTP 200.
	APIError struct {
		Status    int
		Code      int
		Message   string
		permanent bool
	}
)

// New builds a client. base is the API root, for example http://centrifugo:8000/api.
func New(base, apiKey string) *Client {
	return &Client{
		base:   strings.TrimRight(base, "/"),
		apiKey: apiKey,
		http: &http.Client{
			Timeout: 5 * time.Second,
		},
	}
}

// Error returns the Centrifugo error text.
func (e *APIError) Error() string {
	if e == nil {
		return ""
	}
	return fmt.Sprintf("centrifugo status %d code %d: %s", e.Status, e.Code, e.Message)
}

// IsPermanent reports a Centrifugo rejection that retries will not change.
func IsPermanent(err error) bool {
	var apiErr *APIError
	return errors.As(err, &apiErr) && apiErr.permanent
}

// Subscribers returns the current personal-channel connection count.
func (c *Client) Subscribers(ctx context.Context, userID string) (int, error) {
	var result struct {
		NumClients int `json:"num_clients"`
	}
	if err := c.post(ctx, "/presence_stats", map[string]any{"channel": channel(userID)}, &result); err != nil {
		return 0, err
	}
	return result.NumClients, nil
}

// Publish sends one realtime payload. Acceptance is not a display receipt.
func (c *Client) Publish(ctx context.Context, userID string, payload []byte) error {
	var data any
	if err := json.Unmarshal(payload, &data); err != nil {
		return fmt.Errorf("realtime payload: %w", err)
	}
	body := map[string]any{
		"channel":         channel(userID),
		"data":            data,
		"idempotency_key": idempotencyKey(data),
	}
	return c.post(ctx, "/publish", body, nil)
}

func (c *Client) post(ctx context.Context, path string, body any, result any) error {
	raw, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+path, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-API-Key", c.apiKey)
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	payload, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return err
	}
	var envelope struct {
		Error *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
		Result json.RawMessage `json:"result"`
	}
	if len(payload) > 0 {
		if err := json.Unmarshal(payload, &envelope); err != nil {
			return fmt.Errorf("centrifugo body: %w", err)
		}
	}
	if envelope.Error != nil {
		return &APIError{
			Status:    resp.StatusCode,
			Code:      envelope.Error.Code,
			Message:   envelope.Error.Message,
			permanent: resp.StatusCode < 500 && resp.StatusCode != http.StatusTooManyRequests,
		}
	}
	if resp.StatusCode >= 400 {
		return &APIError{
			Status:    resp.StatusCode,
			Message:   resp.Status,
			permanent: resp.StatusCode < 500 && resp.StatusCode != http.StatusTooManyRequests,
		}
	}
	if result != nil && len(envelope.Result) > 0 {
		if err := json.Unmarshal(envelope.Result, result); err != nil {
			return err
		}
	}
	return nil
}

func channel(userID string) string {
	return "personal:#" + userID
}

func idempotencyKey(data any) string {
	object, ok := data.(map[string]any)
	if !ok {
		return ""
	}
	id, _ := object["notificationId"].(string)
	return id
}
