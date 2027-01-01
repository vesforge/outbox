package outbox

import (
	"context"
	"errors"
	"flag"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/console"

	"github.com/vesforge/outbox/core"
)

const defaultPruneAfter = 7 * 24 * time.Hour

var (
	_ laravel.Command = (*relayCommand)(nil)
	_ laravel.Command = (*pruneCommand)(nil)
)

type relayCommand struct {
	cfg Config
}

func (*relayCommand) Name() string { return "outbox:relay" }

func (*relayCommand) Description() string {
	return "Relay pending transactional outbox messages to the configured publisher"
}

func (*relayCommand) LongRunning() bool { return true }

func (cmd *relayCommand) Run(ctx context.Context, c *console.Console) error {
	if cmd.cfg.Publisher == nil {
		return core.ErrNilPublisher
	}

	stores, err := StoresFromContext(ctx, cmd.cfg)
	if err != nil {
		return err
	}

	var opts []core.RelayerOption
	if cmd.cfg.WorkerID != "" {
		opts = append(opts, core.WithWorkerID(cmd.cfg.WorkerID))
	}
	if cmd.cfg.BatchSize > 0 {
		opts = append(opts, core.WithBatchSize(cmd.cfg.BatchSize))
	}
	if cmd.cfg.PollInterval > 0 {
		opts = append(opts, core.WithPollInterval(cmd.cfg.PollInterval))
	}
	if cmd.cfg.LeaseDuration > 0 {
		opts = append(opts, core.WithLeaseDuration(cmd.cfg.LeaseDuration))
	}
	if cmd.cfg.PublishTimeout > 0 {
		opts = append(opts, core.WithPublishTimeout(cmd.cfg.PublishTimeout))
	}
	if cmd.cfg.BaseBackoff > 0 || cmd.cfg.MaxBackoff > 0 {
		opts = append(opts, core.WithBackoff(cmd.cfg.BaseBackoff, cmd.cfg.MaxBackoff))
	}
	if cmd.cfg.Jitter != nil {
		opts = append(opts, core.WithJitter(*cmd.cfg.Jitter))
	}
	if cmd.cfg.Logger != nil {
		opts = append(opts, core.WithLogger(cmd.cfg.Logger))
	}
	if cmd.cfg.ErrorHandler != nil {
		opts = append(opts, core.WithErrorHandler(cmd.cfg.ErrorHandler))
	} else if cmd.cfg.Logger == nil {
		opts = append(opts, core.WithErrorHandler(func(err error) {
			c.Errorf("outbox relayer error: %v", err)
		}))
	}

	relayer, err := core.NewRelayer(stores.Outbox(), cmd.cfg.Publisher, opts...)
	if err != nil {
		return err
	}

	c.Info("Starting outbox relayer...")
	err = relayer.Run(ctx)
	if errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}

type pruneCommand struct {
	cfg       Config
	limit     int
	olderThan time.Duration
}

func (*pruneCommand) Name() string { return "outbox:prune" }

func (*pruneCommand) Description() string {
	return "Prune published outbox records, expired inbox records, and expired idempotency keys"
}

// Flags registers command-line flags on a fresh per-invocation copy of pruneCommand.
func (cmd *pruneCommand) Flags(flags *flag.FlagSet) {
	defaultOlder := cmd.cfg.PruneAfter
	if defaultOlder <= 0 {
		defaultOlder = defaultPruneAfter
	}
	flags.IntVar(&cmd.limit, "limit", core.DefaultPruneLimit, "maximum rows deleted per batch")
	flags.DurationVar(&cmd.olderThan, "older-than", defaultOlder, "retention age for published outbox messages")
}

func (cmd *pruneCommand) Run(ctx context.Context, c *console.Console) error {
	stores, err := StoresFromContext(ctx, cmd.cfg)
	if err != nil {
		return err
	}

	limit := cmd.limit
	if limit <= 0 {
		limit = core.DefaultPruneLimit
	}
	pruneAfter := cmd.olderThan
	if pruneAfter <= 0 {
		pruneAfter = cmd.cfg.PruneAfter
	}
	if pruneAfter <= 0 {
		pruneAfter = defaultPruneAfter
	}

	now := time.Now().UTC()
	outboxCutoff := now.Add(-pruneAfter)

	outboxDeleted, err := pruneLoop(ctx, limit, func(ctx context.Context, batch int) (int64, error) {
		return stores.Outbox().PruneOutbox(ctx, outboxCutoff, batch)
	})
	if err != nil {
		return err
	}

	inboxDeleted, err := pruneLoop(ctx, limit, func(ctx context.Context, batch int) (int64, error) {
		return stores.Inbox().PruneInbox(ctx, now, batch)
	})
	if err != nil {
		return err
	}

	idemDeleted, err := pruneLoop(ctx, limit, func(ctx context.Context, batch int) (int64, error) {
		return stores.Idempotency().PruneIdempotency(ctx, now, batch)
	})
	if err != nil {
		return err
	}

	c.Successf("Pruned outbox=%d inbox=%d idempotency=%d", outboxDeleted, inboxDeleted, idemDeleted)
	return nil
}

func pruneLoop(ctx context.Context, limit int, fn func(context.Context, int) (int64, error)) (int64, error) {
	var total int64
	for {
		if err := ctx.Err(); err != nil {
			return total, err
		}
		deleted, err := fn(ctx, limit)
		total += deleted
		if err != nil {
			return total, err
		}
		if deleted < int64(limit) {
			return total, nil
		}
	}
}
