package bridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/cosmo-local-credit/clc-notifications/internal/authn"
	"github.com/cosmo-local-credit/clc-notifications/internal/core"
	"github.com/cosmo-local-credit/clc-notifications/internal/policy"
	"github.com/cosmo-local-credit/clc-notifications/internal/store"
	"github.com/cosmo-local-credit/clc-notifications/internal/wire"
	"github.com/cosmo-local-credit/clc-notifications/internal/worker"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/wafer-labs/cyclone"
)

type (
	// Config bounds tracker intake.
	Config struct {
		URL              string
		Stream           string
		Consumer         string
		ChainID          int
		MaxInFlight      int
		AckWait          time.Duration
		HandlerTimeout   time.Duration
		ResolveNak       time.Duration
		DBNak            time.Duration
		SwapWait         time.Duration
		SwapWaitAttempts int
	}

	payoutAction int

	// Bridge consumes tracker events and submits one fanout per new notification.
	Bridge struct {
		lo        *slog.Logger
		pool      *pgxpool.Pool
		pg        *store.Store
		directory core.Directory
		worker    *worker.Worker
		rules     policy.Policy
		cfg       Config
		now       func() time.Time
	}
)

const (
	payoutNotify payoutAction = iota
	payoutIgnore
	payoutWait
)

// New builds a bridge. Run opens NATS.
func New(lo *slog.Logger, pool *pgxpool.Pool, pg *store.Store, directory core.Directory, w *worker.Worker, rules policy.Policy, cfg Config) *Bridge {
	if lo == nil {
		lo = slog.Default()
	}
	return &Bridge{
		lo: lo, pool: pool, pg: pg, directory: directory, worker: w, rules: rules, cfg: cfg, now: time.Now,
	}
}

// Run consumes until ctx is cancelled and waits for handlers already in flight.
func (b *Bridge) Run(ctx context.Context) error {
	nc, err := nats.Connect(b.cfg.URL, nats.Name("clc-notifications"))
	if err != nil {
		return fmt.Errorf("nats connect: %w", err)
	}
	defer nc.Close()
	js, err := nc.JetStream()
	if err != nil {
		return err
	}
	_, err = js.UpdateConsumer(b.cfg.Stream, &nats.ConsumerConfig{
		Durable: b.cfg.Consumer, AckPolicy: nats.AckExplicitPolicy, AckWait: b.cfg.AckWait,
		FilterSubjects: []string{subjectTransfer, subjectSwap}, MaxAckPending: b.cfg.MaxInFlight,
	}, nats.Context(ctx))
	if err != nil {
		return fmt.Errorf("configure nats consumer: %w", err)
	}
	// Bind explicitly so unsubscribe never deletes the shared durable consumer.
	sub, err := js.PullSubscribe("", b.cfg.Consumer, nats.Bind(b.cfg.Stream, b.cfg.Consumer))
	if err != nil {
		return fmt.Errorf("nats consumer: %w", err)
	}
	defer func() { _ = sub.Unsubscribe() }()
	slots := make(chan struct{}, b.cfg.MaxInFlight)
	var wg sync.WaitGroup
intake:
	for ctx.Err() == nil {
		batch, err := fetch(ctx, sub)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, nats.ErrTimeout) || errors.Is(err, context.DeadlineExceeded) {
				continue
			}
			b.lo.Warn("nats fetch failed", "error", err)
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
				hctx, cancel := context.WithTimeout(context.Background(), b.cfg.HandlerTimeout)
				defer cancel()
				b.Handle(hctx, msg)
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

// Handle routes one delivery. Malformed events are terminated. Lookup failures are delayed.
func (b *Bridge) Handle(ctx context.Context, msg *nats.Msg) {
	ev, err := ParseEvent(msg.Data)
	if err != nil {
		b.term(msg, "invalid event", err)
		return
	}
	plan, err := Route(msg.Subject, ev, b.now(), b.rules.ClockSkew)
	if err != nil {
		b.term(msg, "invalid event", err)
		return
	}
	if plan.Swap != nil {
		b.recordSwap(ctx, msg, plan.Swap)
		return
	}
	if plan.Ignore || b.ignoredTransfer(plan) {
		b.ack(msg)
		return
	}
	user, err := b.directory.ApprovedByAddress(ctx, plan.Address)
	if err != nil {
		if core.IsPermanent(err) {
			b.ack(msg)
			return
		}
		b.lo.Warn("recipient lookup failed", "event_id", eventID(ev), "error", err)
		b.nak(msg, b.cfg.ResolveNak)
		return
	}
	if plan.Transfer != nil {
		action, err := b.poolPayout(ctx, msg, ev, plan)
		if err != nil {
			b.lo.Warn("pool payout check failed", "event_id", eventID(ev), "error", err)
			delay := b.cfg.DBNak
			if errors.Is(err, core.ErrUnavailable) {
				delay = b.cfg.ResolveNak
			}
			b.nak(msg, delay)
			return
		}
		if action == payoutIgnore {
			b.ack(msg)
			return
		}
		if action == payoutWait {
			b.nak(msg, b.cfg.SwapWait)
			return
		}
	}
	note, input, err := b.render(ctx, ev, plan, user)
	if err != nil {
		b.lo.Warn("notification render failed", "event_id", eventID(ev), "error", err)
		b.nak(msg, b.cfg.DBNak)
		return
	}
	if err := b.commit(ctx, note, input); err != nil {
		b.lo.Warn("notification commit failed", "event_id", note.EventID, "error", err)
		b.nak(msg, b.cfg.DBNak)
		return
	}
	b.ack(msg)
}

func (b *Bridge) ignoredTransfer(plan Plan) bool {
	if plan.Transfer == nil {
		return false
	}
	if authn.IsZeroAddress(plan.Transfer.To) || authn.SameAddress(plan.Transfer.From, plan.Transfer.To) {
		return true
	}
	return false
}

func (b *Bridge) recordSwap(ctx context.Context, msg *nats.Msg, swap *swapRecord) {
	if err := b.pg.RecordSwap(ctx, b.pool, swap.TxHash, swap.Pool, swap.Initiator); err != nil {
		b.lo.Warn("swap record failed", "error", err)
		b.nak(msg, b.cfg.DBNak)
		return
	}
	b.ack(msg)
}

func (b *Bridge) poolPayout(ctx context.Context, msg *nats.Msg, ev Event, plan Plan) (payoutAction, error) {
	pool, err := b.directory.Pool(ctx, b.cfg.ChainID, plan.Transfer.From)
	if err != nil {
		return 0, err
	}
	if !pool.Known {
		return payoutNotify, nil
	}
	if pool.Owner != "" && authn.SameAddress(pool.Owner, plan.Transfer.To) {
		return payoutIgnore, nil
	}
	initiators, err := b.pg.SwapInitiators(ctx, b.pool, ev.TxHash, pool.Address)
	if err != nil {
		return 0, err
	}
	if len(initiators) == 0 {
		return b.waitForSwap(msg)
	}
	for _, initiator := range initiators {
		if authn.SameAddress(initiator, plan.Transfer.To) {
			return payoutIgnore, nil
		}
	}
	return payoutNotify, nil
}

// NumDelivered includes this delivery, and the attempt at the limit notifies.
func (b *Bridge) waitForSwap(msg *nats.Msg) (payoutAction, error) {
	meta, err := msg.Metadata()
	if err != nil {
		return 0, err
	}
	if b.cfg.SwapWaitAttempts < 1 || meta.NumDelivered >= uint64(b.cfg.SwapWaitAttempts) {
		return payoutNotify, nil
	}
	return payoutWait, nil
}

func (b *Bridge) render(ctx context.Context, ev Event, plan Plan, user core.User) (store.Notification, worker.FanoutInput, error) {
	kind, ok := b.rules.KindOf(plan.Kind)
	if !ok {
		return store.Notification{}, worker.FanoutInput{}, fmt.Errorf("kind %s", plan.Kind)
	}
	wallet, err := authn.CanonicalAddress(user.Address)
	if err != nil {
		return store.Notification{}, worker.FanoutInput{}, err
	}
	data, title, body, err := b.copy(ctx, ev, plan, wallet)
	if err != nil {
		return store.Notification{}, worker.FanoutInput{}, err
	}
	raw, err := json.Marshal(data)
	if err != nil {
		return store.Notification{}, worker.FanoutInput{}, err
	}
	eventTime := time.Unix(int64(ev.Timestamp), 0).UTC()
	note := store.Notification{
		EventID:           eventID(ev),
		UserID:            user.ID,
		Kind:              kind.Name,
		Severity:          string(kind.Severity),
		Title:             title,
		Body:              body,
		Data:              raw,
		DeliveryExpiresAt: policy.ExpiresAt(eventTime, kind.AlertLifetime),
	}
	input := worker.FanoutInput{
		UserID:   user.ID,
		Severity: string(kind.Severity),
		AckWait:  kind.DisplayWait,
	}
	return note, input, nil
}

func (b *Bridge) copy(ctx context.Context, ev Event, plan Plan, wallet string) (wire.EventData, string, string, error) {
	data := wire.EventData{WalletAddressTarget: wallet, TxHash: ev.TxHash, TargetURL: "/wallet"}
	if plan.Transfer != nil {
		token, err := b.directory.Token(ctx, b.cfg.ChainID, plan.Transfer.Contract)
		if err != nil {
			return data, "", "", err
		}
		contract, err := authn.CanonicalAddress(plan.Transfer.Contract)
		if err != nil {
			return data, "", "", err
		}
		from, err := authn.CanonicalAddress(plan.Transfer.From)
		if err != nil {
			return data, "", "", err
		}
		title, body := policy.TransferCopy(plan.Transfer.Value, token.Symbol, token.Decimals, token.Known)
		data.TargetURL = policy.TransferTarget(contract)
		data.VoucherID = contract
		data.Amount = plan.Transfer.Value
		data.From = from
		if token.Known {
			data.Symbol = token.Symbol
		}
		return data, title, body, nil
	}
	return data, "", "", fmt.Errorf("event has no transfer")
}

func (b *Bridge) commit(ctx context.Context, note store.Notification, input worker.FanoutInput) error {
	tx, err := b.pool.Begin(ctx)
	if err != nil {
		return err
	}
	tracked, wakeups := cyclone.TrackWakeups(tx)
	defer func() { _ = tracked.Rollback(ctx) }()
	id, created, err := b.pg.InsertNotification(ctx, tracked, note)
	if err != nil {
		return err
	}
	if created {
		input.NotificationID = id
		runID, err := b.worker.Submit(ctx, tracked, input)
		if err != nil {
			return err
		}
		if err := b.pg.SetNotificationRun(ctx, tracked, id, string(runID)); err != nil {
			return err
		}
	}
	if err := tracked.Commit(ctx); err != nil {
		return err
	}
	b.worker.PublishWakeups(ctx, wakeups)
	return nil
}

func (b *Bridge) term(msg *nats.Msg, reason string, err error) {
	b.lo.Error(reason, "subject", msg.Subject, "error", err)
	if err := msg.Term(); err != nil {
		b.lo.Warn("nats term failed", "error", err)
	}
}

func (b *Bridge) nak(msg *nats.Msg, delay time.Duration) {
	if delay <= 0 {
		delay = time.Second
	}
	if err := msg.NakWithDelay(delay); err != nil {
		b.lo.Warn("nats nak failed", "error", err)
	}
}

func (b *Bridge) ack(msg *nats.Msg) {
	if err := msg.Ack(); err != nil {
		b.lo.Warn("nats ack failed", "error", err)
	}
}

func eventID(ev Event) string {
	return fmt.Sprintf("%s:%d", ev.TxHash, ev.Index)
}
