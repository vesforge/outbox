package outbox

import (
	"context"
	"log/slog"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/db"

	"github.com/vesforge/outbox/core"
)

const (
	migrationInitName          = "2026_12_27_000001_create_vesforge_outbox_tables"
	migrationNarrowPollIdxName = "2026_12_29_000002_narrow_vesforge_outbox_pg_poll_index"
	migrationDeadLetterIdxName = "2026_12_30_000003_add_vesforge_outbox_dead_letter_index"
)

// Config configures the Laravel Go outbox package adapter.
type Config struct {
	// Publisher delivers relayed outbox messages to your broker or transport.
	// Required when running the outbox:relay CLI command.
	Publisher core.Publisher

	// Connection names a configured Laravel Go database connection.
	// Empty uses the application's default connection.
	Connection string

	// Schema optionally places tables inside a dedicated PostgreSQL schema.
	Schema string

	// TablePrefix optionally prefixes all outbox, inbox, and idempotency tables.
	TablePrefix string

	// WorkerID identifies this relayer instance when leasing batches.
	WorkerID string

	// BatchSize sets how many records outbox:relay claims per poll cycle.
	BatchSize int

	// PollInterval sets how long outbox:relay waits between polls when idle.
	PollInterval time.Duration

	// LeaseDuration sets how long claimed records remain leased to a worker.
	LeaseDuration time.Duration

	// PublishTimeout bounds each Publisher.Publish call during outbox:relay.
	PublishTimeout time.Duration

	// BaseBackoff sets the initial exponential backoff delay after a failed publish.
	BaseBackoff time.Duration

	// MaxBackoff caps exponential backoff delays.
	MaxBackoff time.Duration

	// Jitter optionally overrides the symmetric backoff jitter fraction in [0, 1].
	Jitter *float64

	// ErrorHandler optionally receives relayer poll/mark errors during outbox:relay.
	ErrorHandler func(error)

	// Logger optionally logs relayer errors when ErrorHandler is nil.
	Logger *slog.Logger

	// PruneAfter sets the retention age used by outbox:prune for published outbox rows (default: 7 days).
	PruneAfter time.Duration
}

var _ laravel.Package = (*Package)(nil)

// Package integrates vesforge/outbox with a Laravel Go application.
type Package struct {
	cfg   Config
	idGen *core.IDGenerator
}

// New creates a Laravel Go Package ready to register in laravel.Options.Packages.
func New(cfg Config) *Package {
	return &Package{cfg: cfg, idGen: core.NewIDGenerator()}
}

// Register validates schema/prefix identifiers and wires embedded schema migrations
// and outbox CLI commands into app.
func (p *Package) Register(app *laravel.Registrar) error {
	if p == nil {
		return nil
	}
	if err := core.ValidateSQLIdentifier(p.cfg.Schema); err != nil {
		return err
	}
	if err := core.ValidateTablePrefix(p.cfg.TablePrefix); err != nil {
		return err
	}
	if app == nil {
		return nil
	}

	cfg := p.cfg
	runMigrate := func(ctx context.Context) error {
		return migrateFromContext(ctx, cfg)
	}
	app.Migrations(
		db.Migration{
			Name:          migrationInitName,
			NoTransaction: true,
			Run:           runMigrate,
		},
		db.Migration{
			Name:          migrationNarrowPollIdxName,
			NoTransaction: true,
			Run:           runMigrate,
		},
		db.Migration{
			Name:          migrationDeadLetterIdxName,
			NoTransaction: true,
			Run:           runMigrate,
		},
	)
	app.Commands(
		&relayCommand{cfg: cfg},
		&pruneCommand{cfg: cfg},
	)
	return nil
}

// Publish persists msg into the outbox using the database connection or active
// transaction carried by ctx (for example inside db.Transaction).
func (p *Package) Publish(ctx context.Context, msg core.Message, opts ...core.OutboxOption) (string, error) {
	var cfg Config
	var idGen *core.IDGenerator
	if p != nil {
		cfg = p.cfg
		idGen = p.idGen
	}
	stores, err := StoresFromContext(ctx, cfg)
	if err != nil {
		return "", err
	}
	allOpts := make([]core.OutboxOption, 0, len(opts)+1)
	if idGen != nil {
		allOpts = append(allOpts, core.WithOutboxIDGenerator(idGen))
	}
	allOpts = append(allOpts, opts...)
	ob, err := core.NewOutbox(stores.Outbox(), allOpts...)
	if err != nil {
		return "", err
	}
	return ob.Publish(ctx, msg)
}

// ProcessInbox deduplicates execution of fn per (consumerGroup, messageID) using
// the database connection or active transaction carried by ctx.
func (p *Package) ProcessInbox(ctx context.Context, consumerGroup, messageID, topic string, fn func(context.Context) error, opts ...core.InboxOption) (bool, error) {
	var cfg Config
	if p != nil {
		cfg = p.cfg
	}
	stores, err := StoresFromContext(ctx, cfg)
	if err != nil {
		return false, err
	}
	inbox, err := core.NewInbox(stores.Inbox(), opts...)
	if err != nil {
		return false, err
	}
	return inbox.Process(ctx, consumerGroup, messageID, topic, fn)
}

// Middleware returns an Idempotency middleware pre-configured with the package's
// database connection, schema, and table prefix.
func (p *Package) Middleware() Idempotency {
	if p == nil {
		return Idempotency{}
	}
	return Idempotency{
		Connection:  p.cfg.Connection,
		Schema:      p.cfg.Schema,
		TablePrefix: p.cfg.TablePrefix,
	}
}
