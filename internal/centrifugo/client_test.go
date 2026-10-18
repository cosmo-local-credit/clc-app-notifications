package centrifugo

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

type (
	handlerTransport struct {
		handler http.Handler
	}
)

func (h handlerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	rec := httptest.NewRecorder()
	h.handler.ServeHTTP(rec, req)
	return rec.Result(), nil
}

func TestPublishAndPresence(t *testing.T) {
	var sawPath, sawKey, sawChannel, sawKeyID string
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sawPath = r.URL.Path
		sawKey = r.Header.Get("X-API-Key")
		body, _ := io.ReadAll(r.Body)
		var payload map[string]any
		_ = json.Unmarshal(body, &payload)
		if channel, ok := payload["channel"].(string); ok {
			sawChannel = channel
		}
		if id, ok := payload["idempotency_key"].(string); ok {
			sawKeyID = id
		}
		if r.URL.Path == "/presence_stats" {
			_, _ = w.Write([]byte(`{"result":{"num_clients":2}}`))
			return
		}
		_, _ = w.Write([]byte(`{"result":{}}`))
	})
	client := New("http://centrifugo.test", "dev-key")
	client.http.Transport = handlerTransport{handler: handler}
	count, err := client.Subscribers(context.Background(), "42")
	if err != nil || count != 2 || sawPath != "/presence_stats" || sawChannel != "personal:#42" || sawKey != "dev-key" {
		t.Fatalf("presence count=%d path=%s channel=%s key=%s err=%v", count, sawPath, sawChannel, sawKey, err)
	}
	payload, _ := json.Marshal(map[string]string{"notificationId": "n1"})
	if err := client.Publish(context.Background(), "42", payload); err != nil {
		t.Fatal(err)
	}
	if sawPath != "/publish" || sawKeyID != "n1" {
		t.Fatalf("publish path=%s id=%s", sawPath, sawKeyID)
	}
}

func TestAPIErrorOnHTTP200IsPermanent(t *testing.T) {
	status := http.StatusOK
	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
		_, _ = w.Write([]byte(`{"error":{"code":102,"message":"bad channel"}}`))
	})
	client := New("http://centrifugo.test", "dev-key")
	client.http.Transport = handlerTransport{handler: handler}
	err := client.Publish(context.Background(), "42", []byte(`{"notificationId":"n1"}`))
	if !IsPermanent(err) {
		t.Fatalf("err = %v", err)
	}
	status = http.StatusServiceUnavailable
	err = client.Publish(context.Background(), "42", []byte(`{"notificationId":"n1"}`))
	if IsPermanent(err) {
		t.Fatalf("temporary err = %v", err)
	}
}
