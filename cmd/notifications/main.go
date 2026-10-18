package main

import (
	"context"
	"errors"
	"flag"
	"net/http"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/labstack/echo/v5"
)

func main() {
	configPath := flag.String("config", "config.toml", "configuration file")
	flag.Parse()
	loadLogger()
	loadConfig(*configPath)
	initPostgres()
	initCore()
	initStore()
	initWorker()
	if ko.HasRole("api") {
		initAPI()
	}
	if ko.HasRole("bridge") {
		initBridge()
	}

	sigCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	bridgeCtx, bridgeCancel := context.WithCancel(context.Background())
	defer bridgeCancel()
	apiCtx, apiCancel := context.WithCancel(context.Background())
	defer apiCancel()
	workerCtx, workerCancel := context.WithCancel(context.Background())
	defer workerCancel()

	var bridgeWG sync.WaitGroup
	var restWG sync.WaitGroup
	if bridgeRun != nil {
		bridgeWG.Go(func() {
			if err := bridgeRun(bridgeCtx); err != nil && !errors.Is(err, context.Canceled) {
				lo.Error("bridge stopped", "error", err)
			}
		})
	}
	if httpHandler != nil {
		restWG.Go(func() {
			err := echo.StartConfig{
				Address:         ko.API.Address,
				HideBanner:      true,
				HidePort:        true,
				GracefulTimeout: ko.Service.Shutdown,
			}.Start(apiCtx, httpHandler)
			if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, http.ErrServerClosed) {
				lo.Error("api stopped", "error", err)
			}
		})
	}
	if ko.HasRole("worker") {
		restWG.Go(func() {
			if err := workers.Start(workerCtx); err != nil && !errors.Is(err, context.Canceled) {
				lo.Error("worker stopped", "error", err)
			}
		})
	}

	<-sigCtx.Done()
	lo.Info("shutdown started")
	bridgeCancel()
	waitFor(&bridgeWG, ko.Service.Shutdown)
	apiCancel()
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), ko.Service.Shutdown)
	defer cancelShutdown()
	if err := workers.Shutdown(shutdownCtx); err != nil {
		lo.Error("cyclone shutdown failed", "error", err)
		return
	}
	workerCancel()
	waitFor(&restWG, ko.Service.Shutdown)
	if pgPool != nil {
		pgPool.Close()
	}
	if corePool != nil {
		corePool.Close()
	}
}

func waitFor(wg *sync.WaitGroup, budget time.Duration) {
	if budget <= 0 {
		budget = 20 * time.Second
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(budget):
		lo.Warn("shutdown budget elapsed")
	}
}
