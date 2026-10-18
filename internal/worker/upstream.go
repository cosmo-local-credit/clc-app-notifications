package worker

import (
	"github.com/cosmo-local-credit/clc-notifications/internal/push"
	"github.com/wafer-labs/cyclone"
)

// classifyPush maps provider failures. Database errors must not be passed here.
func classifyPush(err error) error {
	if err == nil {
		return nil
	}
	if delay, ok := push.RetryAfter(err); ok {
		return cyclone.Snooze(delay)
	}
	if push.IsPermanent(err) {
		return cyclone.Permanent(err)
	}
	return err
}
