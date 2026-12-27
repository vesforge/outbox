package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"strings"

	"github.com/vesforge/outbox/core"
	"github.com/vesforge/outbox/migrations"
)

// ErrNilDB is returned when New receives a nil *sql.DB.
var ErrNilDB = errors.New("postgres: sql.DB is required")

// Option configures a PostgreSQL Store.
type Option func(*Store)

// WithSchema places outbox, inbox, and idempotency tables inside the given PostgreSQL schema.
func WithSchema(schema string) Option {
	return func(s *Store) {
		s.schema = schema
	}
}

// WithTablePrefix prepends a prefix to all table and index names.
// A trailing underscore is added automatically when omitted.
func WithTablePrefix(prefix string) Option {
	return func(s *Store) {
		s.tablePrefix = prefix
	}
}

// WithTxExtractor overrides how active transactions are extracted from context.Context.
// By default, transactions attached via core.WithTx are used.
func WithTxExtractor(fn core.TxExtractor) Option {
	return func(s *Store) {
		if fn != nil {
			s.txExtractor = fn
		}
	}
}

// Store provides PostgreSQL-backed implementations of core.OutboxStore,
// core.InboxStore, and core.IdempotencyStore using database/sql.
type Store struct {
	db          *sql.DB
	schema      string
	tablePrefix string
	txExtractor core.TxExtractor
}

// New constructs a PostgreSQL Store.
func New(db *sql.DB, opts ...Option) (*Store, error) {
	if db == nil {
		return nil, ErrNilDB
	}
	s := &Store{
		db: db,
		txExtractor: func(ctx context.Context) core.DBTX {
			if tx, ok := core.TxFromContext(ctx); ok {
				return tx
			}
			return nil
		},
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	if err := core.ValidateSQLIdentifier(s.schema); err != nil {
		return nil, err
	}
	if err := core.ValidateSQLIdentifier(s.tablePrefix); err != nil {
		return nil, err
	}
	return s, nil
}

// Outbox returns a core.OutboxStore backed by this PostgreSQL store.
func (s *Store) Outbox() *OutboxStore {
	return &OutboxStore{store: s}
}

// Inbox returns a core.InboxStore backed by this PostgreSQL store.
func (s *Store) Inbox() *InboxStore {
	return &InboxStore{store: s}
}

// Idempotency returns a core.IdempotencyStore backed by this PostgreSQL store.
func (s *Store) Idempotency() *IdempotencyStore {
	return &IdempotencyStore{store: s}
}

// Migrate executes the embedded PostgreSQL schema migrations.
func (s *Store) Migrate(ctx context.Context) error {
	if s.schema != "" {
		if _, err := s.db.ExecContext(ctx, fmt.Sprintf("CREATE SCHEMA IF NOT EXISTS %s", s.schema)); err != nil {
			return fmt.Errorf("postgres: create schema %s: %w", s.schema, err)
		}
	}

	entries, err := fs.ReadDir(migrations.PostgresFS, "postgres")
	if err != nil {
		return fmt.Errorf("postgres: read embedded migrations: %w", err)
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".sql") {
			continue
		}
		raw, err := fs.ReadFile(migrations.PostgresFS, "postgres/"+entry.Name())
		if err != nil {
			return fmt.Errorf("postgres: read migration %s: %w", entry.Name(), err)
		}
		stmt := s.rewriteSQL(string(raw))
		if _, err := s.db.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("postgres: apply migration %s: %w", entry.Name(), err)
		}
	}
	return nil
}

func (s *Store) txOrDB(ctx context.Context) core.DBTX {
	if s.txExtractor != nil {
		if tx := s.txExtractor(ctx); tx != nil {
			return tx
		}
	}
	return s.db
}

func (s *Store) normalizedPrefix() string {
	if s.tablePrefix == "" {
		return ""
	}
	if strings.HasSuffix(s.tablePrefix, "_") {
		return s.tablePrefix
	}
	return s.tablePrefix + "_"
}

func (s *Store) tableName(base string) string {
	name := s.normalizedPrefix() + base
	if s.schema != "" {
		return s.schema + "." + name
	}
	return name
}

func (s *Store) rewriteSQL(sqlText string) string {
	prefix := s.normalizedPrefix()
	if s.schema == "" && prefix == "" {
		return sqlText
	}

	replacer := strings.NewReplacer(
		"ON outbox_messages ", "ON "+s.tableName("outbox_messages")+" ",
		"ON inbox_messages ", "ON "+s.tableName("inbox_messages")+" ",
		"ON idempotency_keys ", "ON "+s.tableName("idempotency_keys")+" ",
		"EXISTS outbox_messages ", "EXISTS "+s.tableName("outbox_messages")+" ",
		"EXISTS inbox_messages ", "EXISTS "+s.tableName("inbox_messages")+" ",
		"EXISTS idempotency_keys ", "EXISTS "+s.tableName("idempotency_keys")+" ",
		"idx_outbox_messages_", prefix+"idx_outbox_messages_",
		"idx_inbox_messages_", prefix+"idx_inbox_messages_",
		"idx_idempotency_keys_", prefix+"idx_idempotency_keys_",
	)
	return replacer.Replace(sqlText)
}
