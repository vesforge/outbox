package outbox

import (
	"context"
	"errors"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/console"

	"github.com/vesforge/outbox/core"
)

const (
	defaultPruneAfter = 7 * 24 * time.Hour
	defaultPruneLimit = 1000
)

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

	obStore, _, _, err := StoresFromContext(ctx, cmd.cfg)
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
	if cmd.cfg.BaseBackoff > 0 || cmd.cfg.MaxBackoff > 0 {
		opts = append(opts, core.WithBackoff(cmd.cfg.BaseBackoff, cmd.cfg.MaxBackoff))
	}

	relayer, err := core.NewRelayer(obStore, cmd.cfg.Publisher, opts...)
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
	cfg Config
}

func (*pruneCommand) Name() string { return "outbox:prune" }

func (*pruneCommand) Description() string {
	return "Prune published outbox records, expired inbox records, and expired idempotency keys"
}

func (cmd *pruneCommand) Run(ctx context.Context, c *console.Console) error {
	obStore, inboxStore, idemStore, err := StoresFromContext(ctx, cmd.cfg)
	if err != nil {
		return err
	}

	pruneAfter := cmd.cfg.PruneAfter
	if pruneAfter <= 0 {
		pruneAfter = defaultPruneAfter
	}
	cutoff := time.Now().UTC().Add(-pruneAfter)

	outboxDeleted, err := obStore.Prune(ctx, cutoff, defaultPruneLimit)
	if err != nil {
		return err
	}
	inboxDeleted, err := inboxStore.Prune(ctx, cutoff, defaultPruneLimit)
	if err != nil {
		return err
	}
	idemDeleted, err := idemStore.Prune(ctx, cutoff, defaultPruneLimit)
	if err != nil {
		return err
	}

	c.Successf("Pruned outbox=%d inbox=%d idempotency=%d", outboxDeleted, inboxDeleted, idemDeleted)
	return nil
}
