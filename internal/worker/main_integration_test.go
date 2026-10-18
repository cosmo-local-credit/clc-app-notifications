//go:build integration

package worker

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go/modules/postgres"
)

func TestMain(m *testing.M) {
	os.Exit(integrationMain(m))
}

func integrationMain(m *testing.M) int {
	if os.Getenv("CYCLONETEST_DSN") != "" {
		return m.Run()
	}
	if dsn := os.Getenv("NOTIFICATIONS_TEST_DSN"); dsn != "" {
		if err := os.Setenv("CYCLONETEST_DSN", dsn); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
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
		err = os.Setenv("CYCLONETEST_DSN", dsn)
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
		code = 1
	}
	return code
}
