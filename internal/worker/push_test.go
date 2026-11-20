package worker

import (
	"testing"
	"time"

	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
)

func TestPushRetryUsesDeadline(t *testing.T) {
	now := time.Now()
	deadline := now.Add(time.Second)
	job := &river.Job[deliveryArgs]{
		JobRow: &rivertype.JobRow{Attempt: 3},
		Args:   deliveryArgs{NotAfter: deadline},
	}
	w := &pushWorker{}
	if retry := w.NextRetry(job); !retry.Equal(deadline) {
		t.Fatalf("retry = %s, want expiry %s", retry, deadline)
	}
	job.Args.NotAfter = now.Add(time.Hour)
	if retry := w.NextRetry(job); retry.Before(now.Add(8*time.Second)) || retry.After(now.Add(9*time.Second)) {
		t.Fatalf("retry = %s, want eight-second backoff", retry)
	}
}
