package jetstream

import (
	"errors"
	"testing"

	"github.com/nats-io/nats.go"
)

func TestFetchReachesSubscriptionValidation(t *testing.T) {
	_, err := fetch(t.Context(), new(nats.Subscription))
	if !errors.Is(err, nats.ErrTypeSubscription) {
		t.Fatalf("fetch options rejected before subscription validation: %v", err)
	}
}
