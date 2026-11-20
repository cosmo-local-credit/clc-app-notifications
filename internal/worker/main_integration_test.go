//go:build integration

package worker

import (
	"os"
	"testing"

	"github.com/cosmo-local-credit/clc-notifications/internal/testdb"
)

func TestMain(m *testing.M) { os.Exit(testdb.Run(m)) }
