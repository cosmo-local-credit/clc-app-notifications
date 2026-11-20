package messaging

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/cosmo-local-credit/clc-notifications/internal/authn"
	"github.com/cosmo-local-credit/clc-notifications/internal/core"
	"github.com/cosmo-local-credit/clc-notifications/internal/jetstream"
	"github.com/cosmo-local-credit/clc-notifications/internal/policy"
	"github.com/cosmo-local-credit/clc-notifications/internal/store"
	"github.com/cosmo-local-credit/clc-notifications/internal/wire"
	"github.com/cosmo-local-credit/clc-notifications/internal/worker"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/wafer-labs/cyclone"
)

type (
	// Directory resolves recipients and the sender's display name in clc-core.
	Directory interface {
		ApprovedByID(ctx context.Context, userID string) (core.User, error)
		Username(ctx context.Context, userID string) (string, error)
	}

	// Publisher sends one payload on a user's Centrifugo channel.
	Publisher interface {
		Publish(ctx context.Context, userID string, payload []byte) error
	}

	// Config bounds messaging intake.
	Config struct {
		URL            string
		Stream         string
		Consumer       string
		MaxInFlight    int
		AckWait        time.Duration
		HandlerTimeout time.Duration
		ResolveNak     time.Duration
		DBNak          time.Duration
		StaleAfter     time.Duration
		SetupRetry     time.Duration
	}

	// Intake consumes MESSAGING and settles each delivery after its notifications commit.
	Intake struct {
		lo        *slog.Logger
		pool      *pgxpool.Pool
		pg        *store.Store
		directory Directory
		worker    *worker.Worker
		realtime  Publisher
		rules     policy.Policy
		cfg       Config
		now       func() time.Time
	}

	// Opts are the intake dependencies.
	Opts struct {
		Logger    *slog.Logger
		Pool      *pgxpool.Pool
		Store     *store.Store
		Directory Directory
		Worker    *worker.Worker
		Realtime  Publisher
		Rules     policy.Policy
	}

	settle int

	// outcome is how one delivery is settled.
	outcome struct {
		settle settle
		delay  time.Duration
		reason string
		err    error
	}
)

const (
	settleAck settle = iota
	settleNak
	settleTerm

	syncTimeout = 2 * time.Second
)

var (
	errUnavailable = errors.New("lookup unavailable")
)

// New builds an intake. Run opens NATS.
func New(o Opts, cfg Config) *Intake {
	lo := o.Logger
	if lo == nil {
		lo = slog.Default()
	}
	return &Intake{
		lo: lo, pool: o.Pool, pg: o.Store, directory: o.Directory, worker: o.Worker,
		realtime: o.Realtime, rules: o.Rules, cfg: cfg, now: time.Now,
	}
}

// Run consumes until ctx is cancelled. The stream may not exist yet during a
// rollout, so a failed setup is retried instead of stopping the process.
func (i *Intake) Run(ctx context.Context) error {
	retry := i.cfg.SetupRetry
	if retry <= 0 {
		retry = 10 * time.Second
	}
	for {
		err := jetstream.Consume(ctx, i.lo, jetstream.Consumer{
			URL: i.cfg.URL, Stream: i.cfg.Stream, Durable: i.cfg.Consumer,
			Subjects: []string{SubjectPrefix + ">"}, MaxInFlight: i.cfg.MaxInFlight,
			AckWait: i.cfg.AckWait, HandlerTimeout: i.cfg.HandlerTimeout,
		}, i.Handle)
		if ctx.Err() != nil || err == nil {
			return nil
		}
		i.lo.Warn("messaging consumer setup failed", "stream", i.cfg.Stream, "error", err)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(retry):
		}
	}
}

// Handle settles one delivery. Malformed events are terminated. Lookup and
// database failures are delayed, and nothing is acked before its notifications commit.
func (i *Intake) Handle(ctx context.Context, msg *nats.Msg) {
	out := i.process(ctx, msg.Subject, msg.Data)
	switch out.settle {
	case settleTerm:
		i.lo.Error("invalid messaging event", "subject", msg.Subject, "error", out.err)
		if err := msg.Term(); err != nil {
			i.lo.Warn("nats term failed", "error", err)
		}
	case settleNak:
		i.lo.Warn("messaging event delayed", "subject", msg.Subject, "reason", out.reason, "error", out.err)
		delay := out.delay
		if delay <= 0 {
			delay = time.Second
		}
		if err := msg.NakWithDelay(delay); err != nil {
			i.lo.Warn("nats nak failed", "error", err)
		}
	default:
		if err := msg.Ack(); err != nil {
			i.lo.Warn("nats ack failed", "error", err)
		}
	}
}

func (i *Intake) process(ctx context.Context, subject string, data []byte) outcome {
	ev, err := ParseEvent(data)
	if err != nil {
		return outcome{settle: settleTerm, err: err}
	}
	now := i.now()
	plan, err := Route(subject, ev, now, i.rules.ClockSkew)
	if err != nil {
		return outcome{settle: settleTerm, err: err}
	}
	notes, inputs, err := i.render(ctx, plan, now)
	if errors.Is(err, errUnavailable) {
		return outcome{settle: settleNak, delay: i.cfg.ResolveNak, reason: "lookup", err: err}
	}
	if err != nil {
		return outcome{settle: settleNak, delay: i.cfg.DBNak, reason: "render", err: err}
	}
	if err := i.commit(ctx, notes, inputs); err != nil {
		return outcome{settle: settleNak, delay: i.cfg.DBNak, reason: "commit", err: err}
	}
	i.publishSync(ctx, plan)
	return outcome{settle: settleAck}
}

// render builds one notification per alerted member. A member who is no longer
// approved gets nothing.
func (i *Intake) render(ctx context.Context, plan Plan, now time.Time) ([]store.Notification, []worker.FanoutInput, error) {
	var notes []store.Notification
	var inputs []worker.FanoutInput
	sender := ""
	for _, delivery := range plan.Notify {
		kind, ok := i.rules.KindOf(delivery.Kind)
		if !ok {
			return nil, nil, fmt.Errorf("kind %s is not configured", delivery.Kind)
		}
		user, err := i.directory.ApprovedByID(ctx, delivery.UserID)
		if core.IsPermanent(err) {
			continue
		}
		if err != nil {
			return nil, nil, fmt.Errorf("%w: recipient: %w", errUnavailable, err)
		}
		wallet, err := authn.CanonicalAddress(user.Address)
		if err != nil {
			continue
		}
		if sender == "" && delivery.Kind != policy.KindHelpdeskReply {
			if delivery.Kind == policy.KindPoolVoucherAdmitted {
				sender = "resource"
			} else if plan.ActorID != "0" && plan.ActorID != "" {
				name, err := i.directory.Username(ctx, plan.ActorID)
				if err != nil {
					return nil, nil, fmt.Errorf("%w: sender: %w", errUnavailable, err)
				}
				sender = policy.SenderName(name)
			} else {
				sender = shortenedAddress(plan.ActorAddress)
			}
		}
		var title, body string
		if delivery.Kind == policy.KindPoolVoucherAdmitted && plan.Resource != nil {
			title, body, ok = "Voucher added to Pool", plan.Resource.VoucherName+" was approved in "+plan.Resource.Name+".", true
		} else if isSafeApprovalKind(delivery.Kind) && plan.SafeApproval != nil {
			title, body = safeApprovalCopy(delivery.Kind, sender, plan.Resources, plan.SafeApproval)
			ok = true
		} else {
			title, body, ok = policy.MessagingCopy(delivery.Kind, sender)
		}
		if !ok {
			return nil, nil, fmt.Errorf("kind %s has no copy", delivery.Kind)
		}
		targetURL := policy.MessageTarget(plan.ConversationID)
		conversationID := strconv.FormatInt(plan.ConversationID, 10)
		if delivery.Kind == policy.KindPoolVoucherAdmitted && plan.Resource != nil {
			targetURL = "/pools/" + plan.Resource.Address
			conversationID = ""
		}
		data := wire.EventData{
			TargetURL: targetURL, WalletAddressTarget: wallet, ConversationID: conversationID,
		}
		if isSafeApprovalKind(delivery.Kind) && plan.SafeApproval != nil {
			data.TargetURL = "/?tab=activity&section=notifications&safe=" + plan.SafeApproval.SafeAddress + "&safeTx=" + plan.SafeApproval.SafeTxHash
			data.ConversationID = ""
			data.ActorAddress = plan.ActorAddress
			data.ActorUsername = sender
			data.SafeAddress = plan.SafeApproval.SafeAddress
			data.SafeTxHash = plan.SafeApproval.SafeTxHash
			data.Approvals = plan.SafeApproval.Approvals
			data.ApprovalsRequired = plan.SafeApproval.ApprovalsRequired
			data.SafeAction = plan.SafeApproval.Action
			data.TransactionKind = plan.SafeApproval.TransactionKind
			for _, resource := range plan.Resources {
				data.Resources = append(data.Resources, wire.Resource{Kind: resource.Kind, Address: resource.Address, Name: resource.Name,
					VoucherAddress: resource.VoucherAddress, VoucherName: resource.VoucherName})
			}
		}
		raw, err := json.Marshal(data)
		if err != nil {
			return nil, nil, err
		}
		notes = append(notes, store.Notification{
			EventID:           plan.NotificationEventID(),
			UserID:            user.ID,
			Kind:              kind.Name,
			Severity:          string(kind.Severity),
			Title:             title,
			Body:              body,
			Data:              raw,
			DeliveryExpiresAt: policy.MessagingExpiresAt(plan.OccurredAt, now, kind.AlertLifetime, i.cfg.StaleAfter),
		})
		inputs = append(inputs, worker.FanoutInput{
			UserID:   user.ID,
			Severity: string(kind.Severity),
			AckWait:  kind.DisplayWait,
		})
	}
	return notes, inputs, nil
}

func shortenedAddress(address string) string {
	if len(address) < 12 {
		return "A Safe signer"
	}
	return address[:6] + "…" + address[len(address)-4:]
}

func safeApprovalCopy(kind, actor string, resources []Resource, approval *SafeApproval) (string, string) {
	title := "Safe action signed"
	verb := "signed "
	switch kind {
	case policy.KindSafeProposed:
		title, verb = "Safe action proposed", "proposed "
	case policy.KindSafeApproved:
		title, verb = "Safe action approved", "approved "
	case policy.KindSafeRejectionProposed:
		title, verb = "Safe rejection proposed", "proposed a rejection for "
	case policy.KindSafeRejectionConfirmed:
		title, verb = "Safe rejection signed", "signed the rejection for "
	case policy.KindSafeRejectionApproved:
		title, verb = "Safe rejection approved", "approved the rejection for "
	}
	names := make([]string, 0, min(3, len(resources)))
	for _, resource := range resources[:min(3, len(resources))] {
		names = append(names, resource.Name)
	}
	resourceNames := strings.Join(names, ", ")
	if len(resources) > 3 {
		resourceNames += fmt.Sprintf(" and %d more", len(resources)-3)
	}
	action := "a Safe action for " + resourceNames
	if approval.Action == "approve_voucher" && len(resources) > 0 && resources[0].VoucherName != "" {
		action = "adding " + resources[0].VoucherName + " to " + resources[0].Name
	}
	progress := fmt.Sprintf(" (%d/%d signers).", approval.Approvals, approval.ApprovalsRequired)
	return title, actor + " " + verb + action + progress
}

// commit stores every notification and its fanout run in one transaction. A
// replayed event inserts nothing and submits nothing.
func (i *Intake) commit(ctx context.Context, notes []store.Notification, inputs []worker.FanoutInput) error {
	if len(notes) == 0 {
		return nil
	}
	tx, err := i.pool.Begin(ctx)
	if err != nil {
		return err
	}
	tracked, wakeups := cyclone.TrackWakeups(tx)
	defer func() { _ = tracked.Rollback(ctx) }()
	for n, note := range notes {
		id, created, err := i.pg.InsertNotification(ctx, tracked, note)
		if err != nil {
			return err
		}
		if !created {
			continue
		}
		input := inputs[n]
		input.NotificationID = id
		runID, err := i.worker.Submit(ctx, tracked, input)
		if err != nil {
			return err
		}
		if err := i.pg.SetNotificationRun(ctx, tracked, id, string(runID)); err != nil {
			return err
		}
	}
	if err := tracked.Commit(ctx); err != nil {
		return err
	}
	i.worker.PublishWakeups(ctx, wakeups)
	return nil
}

// publishSync tells every other member to refetch. It stores nothing; a lost
// publication costs only latency, because the app polls.
func (i *Intake) publishSync(ctx context.Context, plan Plan) {
	if len(plan.Sync) == 0 || i.realtime == nil {
		return
	}
	body, err := json.Marshal(wire.MessagingSync(plan.ConversationID))
	if err != nil {
		i.lo.Warn("messaging sync encode failed", "error", err)
		return
	}
	for _, userID := range plan.Sync {
		publishCtx, cancel := context.WithTimeout(ctx, syncTimeout)
		err := i.realtime.Publish(publishCtx, userID, body)
		cancel()
		if err != nil {
			i.lo.Warn("messaging sync publish failed", "event_id", plan.EventID, "user_id", userID, "error", err)
		}
	}
}
