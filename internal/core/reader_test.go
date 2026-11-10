package core

import (
	"context"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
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

func TestPoolLookupReturnsOwnerAndCachesIt(t *testing.T) {
	dsn := os.Getenv("NOTIFICATIONS_TEST_DSN")
	if dsn == "" {
		t.Skip("NOTIFICATIONS_TEST_DSN is not set")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS pools (
			id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
			chain_id integer NOT NULL,
			address text NOT NULL,
			owner_address text
		)
	`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM pools`); err != nil {
		t.Fatal(err)
	}
	address := "0xAaAaAaAaAaAaAaAaAaAaAaAaAaAaAaAaAaAaAaAa"
	if _, err := pool.Exec(ctx, `
		INSERT INTO pools (chain_id, address, owner_address)
		VALUES (100, $1, '0xBbBbBbBbBbBbBbBbBbBbBbBbBbBbBbBbBbBbBbBb')
	`, address); err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1_700_000_000, 0).UTC()
	reader := NewReader(pool, 100, time.Minute)
	reader.now = func() time.Time { return now }
	got, err := reader.Pool(ctx, 100, address)
	if err != nil || !got.Known || got.Owner != "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb" {
		t.Fatalf("pool = %+v, %v", got, err)
	}
	if _, err := pool.Exec(ctx, `UPDATE pools SET owner_address = '0xCcCcCcCcCcCcCcCcCcCcCcCcCcCcCcCcCcCcCcCc'`); err != nil {
		t.Fatal(err)
	}
	cached, err := reader.Pool(ctx, 100, address)
	if err != nil || cached.Owner != got.Owner {
		t.Fatalf("cached pool = %+v, %v", cached, err)
	}
	miss, err := reader.Pool(ctx, 42220, address)
	if err != nil || miss.Known {
		t.Fatalf("other chain = %+v, %v", miss, err)
	}
	now = now.Add(2 * time.Minute)
	fresh, err := reader.Pool(ctx, 100, address)
	if err != nil || fresh.Owner != "0xcccccccccccccccccccccccccccccccccccccccc" {
		t.Fatalf("refreshed pool = %+v, %v", fresh, err)
	}
}

func TestUsernameReadsCoreUsers(t *testing.T) {
	dsn := os.Getenv("NOTIFICATIONS_TEST_DSN")
	if dsn == "" {
		t.Skip("NOTIFICATIONS_TEST_DSN is not set")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS users (
			id integer PRIMARY KEY,
			blockchain_address text NOT NULL,
			status text NOT NULL,
			username text
		)
	`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM users`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO users (id, blockchain_address, status, username) VALUES
			(1, '0x1111111111111111111111111111111111111111', 'APPROVED', 'amina'),
			(2, '0x2222222222222222222222222222222222222222', 'APPROVED', NULL)
	`); err != nil {
		t.Fatal(err)
	}
	reader := NewReader(pool, 100, time.Minute)
	for id, want := range map[string]string{"1": "amina", "2": "", "3": ""} {
		got, err := reader.Username(ctx, id)
		if err != nil || got != want {
			t.Fatalf("Username(%s) = %q, %v", id, got, err)
		}
	}
}
