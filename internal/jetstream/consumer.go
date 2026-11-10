// Package jetstream runs one durable JetStream pull consumer.
package jetstream

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
)

type (
	// Consumer is one durable pull consumer on a stream.
	Consumer struct {
		URL            string
		Stream         string
		Durable        string
		Subjects       []string
		MaxInFlight    int
		AckWait        time.Duration
		HandlerTimeout time.Duration
	}

	// Handler settles one delivery. It must ack, nak, or term the message.
	Handler func(ctx context.Context, msg *nats.Msg)
)

// Consume configures the durable consumer and runs handlers until ctx is cancelled.
// It waits for handlers already in flight. An error means the consumer was never set up.
func Consume(ctx context.Context, lo *slog.Logger, c Consumer, handle Handler) error {
	nc, err := nats.Connect(c.URL, nats.Name("clc-notifications"))
	if err != nil {
		return fmt.Errorf("nats connect: %w", err)
	}
	defer nc.Close()
	js, err := nc.JetStream()
	if err != nil {
		return err
	}
	_, err = js.UpdateConsumer(c.Stream, &nats.ConsumerConfig{
		Durable: c.Durable, AckPolicy: nats.AckExplicitPolicy, AckWait: c.AckWait,
		FilterSubjects: c.Subjects, MaxAckPending: c.MaxInFlight,
	}, nats.Context(ctx))
	if err != nil {
		return fmt.Errorf("configure nats consumer: %w", err)
	}
	// Bind explicitly so unsubscribe never deletes the shared durable consumer.
	sub, err := js.PullSubscribe("", c.Durable, nats.Bind(c.Stream, c.Durable))
	if err != nil {
		return fmt.Errorf("nats consumer: %w", err)
	}
	defer func() { _ = sub.Unsubscribe() }()
	slots := make(chan struct{}, c.MaxInFlight)
	var wg sync.WaitGroup
intake:
	for ctx.Err() == nil {
		batch, err := fetch(ctx, sub)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, nats.ErrTimeout) || errors.Is(err, context.DeadlineExceeded) {
				continue
			}
			lo.Warn("nats fetch failed", "stream", c.Stream, "error", err)
			continue
		}
		for _, msg := range batch {
			if ctx.Err() != nil {
				break
			}
			select {
			case slots <- struct{}{}:
			case <-ctx.Done():
				break intake
			}
			wg.Add(1)
			go func(msg *nats.Msg) {
				defer wg.Done()
				defer func() { <-slots }()
				hctx, cancel := context.WithTimeout(context.Background(), c.HandlerTimeout)
				defer cancel()
				handle(hctx, msg)
			}(msg)
		}
	}
	wg.Wait()
	return nil
}

func fetch(ctx context.Context, sub *nats.Subscription) ([]*nats.Msg, error) {
	fetchCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	return sub.Fetch(1, nats.Context(fetchCtx))
}
