package core

import (
	"strconv"
	"sync"
	"testing"
	"time"
)

func TestCacheConcurrentEviction(t *testing.T) {
	r := NewReader(nil, 1, time.Hour)
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		<-start
		for i := range 5 * cacheCap {
			key := strconv.Itoa(i)
			r.store(key, User{ID: key}, nil, false)
		}
	})
	wg.Go(func() {
		<-start
		for range 10 * cacheCap {
			r.cached(r.byID, "42")
		}
	})
	close(start)
	wg.Wait()
	key := strconv.Itoa(5*cacheCap - 1)
	user, err := r.ApprovedByID(t.Context(), key)
	if err != nil || user.ID != key {
		t.Fatalf("last cached user = %+v, %v", user, err)
	}
}
