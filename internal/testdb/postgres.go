//go:build integration

// Package testdb runs integration tests against isolated Postgres schemas.
package testdb

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
)

const dsnEnv = "NOTIFICATIONS_TEST_DSN"

// Run starts a scratch Postgres container if a test database was not supplied.
func Run(m *testing.M) int {
	if os.Getenv(dsnEnv) != "" {
		return m.Run()
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	container, err := postgres.Run(ctx, "postgres:16-alpine",
		postgres.WithDatabase("notifications_test"),
		postgres.WithUsername("postgres"), postgres.WithPassword("postgres"), postgres.BasicWaitStrategies())
	if err != nil {
		fmt.Fprintln(os.Stderr, "start test Postgres:", err)
		return 1
	}
	dsn, err := container.ConnectionString(ctx, "sslmode=disable")
	if err == nil {
		err = os.Setenv(dsnEnv, dsn)
	}
	code := 1
	if err != nil {
		fmt.Fprintln(os.Stderr, "configure test Postgres:", err)
	} else {
		code = m.Run()
	}
	stopCtx, stop := context.WithTimeout(context.Background(), 15*time.Second)
	defer stop()
	if err := container.Terminate(stopCtx); err != nil {
		fmt.Fprintln(os.Stderr, "stop test Postgres:", err)
		return 1
	}
	return code
}

// Open creates a schema and returns a pool scoped to it for this test.
func Open(t *testing.T) *pgxpool.Pool {
	t.Helper()
	ctx := t.Context()
	// River prefixes Postgres notification channels with the schema name.
	name := "nt_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	schema := pgx.Identifier{name}.Sanitize()
	admin, err := pgx.Connect(ctx, os.Getenv(dsnEnv))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = admin.Close(context.Background()) })
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	cfg, err := pgxpool.ParseConfig(os.Getenv(dsnEnv))
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = name
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}
