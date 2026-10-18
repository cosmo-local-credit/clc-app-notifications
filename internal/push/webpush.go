package push

import (
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	webpush "github.com/SherClockHolmes/webpush-go"
)

const (
	// MaxPayloadBytes is the encrypted Web Push payload cap.
	MaxPayloadBytes = 4096
)

type (
	// Key is one VAPID version.
	Key struct {
		Version    string
		PublicKey  string
		PrivateKey string
	}

	// Subscription is the stored endpoint and keys for one version.
	Subscription struct {
		Endpoint     string
		P256dh       string
		Auth         string
		VAPIDVersion string
	}

	// Request is one send. DeliveryID is logged, not used as a provider idempotency key.
	Request struct {
		Subscription Subscription
		Payload      []byte
		TTL          int
		Urgency      string
		Topic        string
	}

	// Sender sends Web Push with the key version stored on the subscription.
	Sender struct {
		subscriber    string
		keys          map[string]Key
		client        *http.Client
		allowInsecure bool
	}
)

// NewSender builds a sender. keys must contain every version that is still stored.
func NewSender(subscriber string, keys map[string]Key, allowInsecure bool) *Sender {
	return &Sender{
		subscriber:    subscriber,
		keys:          keys,
		client:        NewHTTPClient(allowInsecure),
		allowInsecure: allowInsecure,
	}
}

// Send delivers one notification. The caller bounds ctx by the alert deadline.
func (s *Sender) Send(ctx context.Context, req Request) (string, error) {
	if len(req.Payload) == 0 || len(req.Payload) > MaxPayloadBytes {
		return "", &Error{permanent: true, err: fmt.Errorf("push payload size")}
	}
	if err := ValidateEndpoint(req.Subscription.Endpoint, s.allowInsecure); err != nil {
		return "", &Error{permanent: true, err: err}
	}
	if err := ValidateKeys(req.Subscription.P256dh, req.Subscription.Auth); err != nil {
		return "", &Error{permanent: true, err: err}
	}
	key, ok := s.keys[req.Subscription.VAPIDVersion]
	if !ok {
		return "", &Error{permanent: true, err: fmt.Errorf("unknown vapid version")}
	}
	if req.TTL <= 0 {
		return "", &Error{permanent: true, err: fmt.Errorf("push ttl expired")}
	}
	response, err := webpush.SendNotificationWithContext(ctx, req.Payload, &webpush.Subscription{
		Endpoint: req.Subscription.Endpoint,
		Keys: webpush.Keys{
			P256dh: req.Subscription.P256dh,
			Auth:   req.Subscription.Auth,
		},
	}, &webpush.Options{
		HTTPClient:      s.client,
		Subscriber:      s.subscriber,
		VAPIDPublicKey:  key.PublicKey,
		VAPIDPrivateKey: key.PrivateKey,
		TTL:             req.TTL,
		Urgency:         urgency(req.Urgency),
		Topic:           req.Topic,
		AuthScheme:      authScheme(req.Subscription.Endpoint),
	})
	if err != nil {
		return "", err
	}
	defer func() { _ = response.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 4096))
	if response.StatusCode == http.StatusNotFound || response.StatusCode == http.StatusGone {
		return "", &Error{Status: response.StatusCode, gone: true, err: fmt.Errorf("subscription gone")}
	}
	if response.StatusCode == http.StatusTooManyRequests {
		return "", &Error{Status: response.StatusCode, RetryAfter: retryAfter(response.Header.Get("Retry-After")), err: fmt.Errorf("push rate limited")}
	}
	if response.StatusCode >= 500 {
		return "", &Error{Status: response.StatusCode, err: fmt.Errorf("push status %d", response.StatusCode)}
	}
	if response.StatusCode >= 400 {
		return "", &Error{Status: response.StatusCode, permanent: true, err: fmt.Errorf("push status %d", response.StatusCode)}
	}
	return response.Header.Get("Location"), nil
}

// ValidateKeys checks the Web Push key lengths.
func ValidateKeys(p256dh, auth string) error {
	pub, err := decodeKey(p256dh)
	if err != nil || len(pub) != 65 {
		return fmt.Errorf("p256dh key")
	}
	secret, err := decodeKey(auth)
	if err != nil || len(secret) != 16 {
		return fmt.Errorf("auth key")
	}
	return nil
}

// TopicFor collapses pending pushes for one notification. The topic is 32 characters.
func TopicFor(notificationID string) string {
	compact := strings.ReplaceAll(notificationID, "-", "")
	if len(compact) > 32 {
		return compact[:32]
	}
	return compact
}

func decodeKey(value string) ([]byte, error) {
	if raw, err := base64.RawURLEncoding.DecodeString(value); err == nil {
		return raw, nil
	}
	if raw, err := base64.URLEncoding.DecodeString(value); err == nil {
		return raw, nil
	}
	return base64.StdEncoding.DecodeString(value)
}

func urgency(value string) webpush.Urgency {
	switch value {
	case "normal":
		return webpush.UrgencyNormal
	case "low":
		return webpush.UrgencyLow
	default:
		return webpush.UrgencyHigh
	}
}

func authScheme(endpoint string) webpush.AuthScheme {
	lower := strings.ToLower(endpoint)
	if strings.Contains(lower, "googleapis.com") {
		return webpush.WebPush
	}
	return webpush.Vapid
}

func retryAfter(value string) time.Duration {
	value = strings.TrimSpace(value)
	if value == "" {
		return 5 * time.Second
	}
	if seconds, err := strconv.Atoi(value); err == nil && seconds > 0 {
		return time.Duration(seconds) * time.Second
	}
	if when, err := http.ParseTime(value); err == nil {
		delay := time.Until(when)
		if delay > 0 {
			return delay
		}
	}
	return 5 * time.Second
}
