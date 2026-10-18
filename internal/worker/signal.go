package worker

import (
	"context"
	"errors"

	"github.com/wafer-labs/cyclone"
)

// SignalRun delivers a display signal. A finished or purged run is success.
func SignalRun(ctx context.Context, client *cyclone.Client, runID cyclone.RunID, name string) error {
	if client == nil || runID == "" {
		return nil
	}
	err := client.Signal(ctx, runID, name, DisplayAck{})
	if errors.Is(err, cyclone.ErrAlreadyTerminal) || errors.Is(err, cyclone.ErrRunNotFound) {
		return nil
	}
	return err
}
