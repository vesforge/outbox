package mysql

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
var ErrNilDB = errors.New("mysql: sql.DB is required")

// Option configures a MySQL Store.
type Option func(*Store)

// WithTablePrefix prepends a prefix to all table names.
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

// Store provides MySQL-backed implementations of core.OutboxStore,
// core.InboxStore, and core.IdempotencyStore using database/sql.
type Store struct {
	db          *sql.DB
	tablePrefix string
	txExtractor core.TxExtractor
}

// New constructs a MySQL Store.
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
	if err := core.ValidateSQLIdentifier(s.tablePrefix); err != nil {
		return nil, err
	}
	return s, nil
}

// Outbox returns a core.OutboxStore backed by this MySQL store.
func (s *Store) Outbox() *OutboxStore {
	return &OutboxStore{store: s}
}

// Inbox returns a core.InboxStore backed by this MySQL store.
func (s *Store) Inbox() *InboxStore {
	return &InboxStore{store: s}
}

// Idempotency returns a core.IdempotencyStore backed by this MySQL store.
func (s *Store) Idempotency() *IdempotencyStore {
	return &IdempotencyStore{store: s}
}

// Migrate executes the embedded MySQL schema migrations statement-by-statement.
func (s *Store) Migrate(ctx context.Context) error {
	entries, err := fs.ReadDir(migrations.MySQLFS, "mysql")
	if err != nil {
		return fmt.Errorf("mysql: read embedded migrations: %w", err)
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".sql") {
			continue
		}
		raw, err := fs.ReadFile(migrations.MySQLFS, "mysql/"+entry.Name())
		if err != nil {
			return fmt.Errorf("mysql: read migration %s: %w", entry.Name(), err)
		}
		sqlText := s.rewriteSQL(string(raw))
		for _, stmt := range splitStatements(sqlText) {
			if _, err := s.db.ExecContext(ctx, stmt); err != nil {
				return fmt.Errorf("mysql: apply migration %s: %w", entry.Name(), err)
			}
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
	return s.normalizedPrefix() + base
}

func (s *Store) rewriteSQL(sqlText string) string {
	prefix := s.normalizedPrefix()
	if prefix == "" {
		return sqlText
	}
	replacer := strings.NewReplacer(
		"EXISTS outbox_messages ", "EXISTS "+s.tableName("outbox_messages")+" ",
		"EXISTS inbox_messages ", "EXISTS "+s.tableName("inbox_messages")+" ",
		"EXISTS idempotency_keys ", "EXISTS "+s.tableName("idempotency_keys")+" ",
	)
	return replacer.Replace(sqlText)
}

func splitStatements(sqlText string) []string {
	parts := strings.Split(sqlText, ";")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		trimmed := strings.TrimSpace(p)
		if trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}
