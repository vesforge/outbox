// Package postgres implements core.OutboxStore, core.InboxStore, and
// core.IdempotencyStore for PostgreSQL using database/sql.
package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"hash/fnv"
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
// Maximum prefix length is 20 bytes so index names stay within PostgreSQL's 63-byte limit.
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
	if err := core.ValidateTablePrefix(s.tablePrefix); err != nil {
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

// Migrate executes the embedded PostgreSQL schema migrations inside a
// transaction serialized by pg_advisory_xact_lock.
func (s *Store) Migrate(ctx context.Context) error {
	entries, err := fs.ReadDir(migrations.PostgresFS, "postgres")
	if err != nil {
		return fmt.Errorf("postgres: read embedded migrations: %w", err)
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("postgres: begin migration tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock($1)", s.migrationLockKey()); err != nil {
		return fmt.Errorf("postgres: acquire migration advisory lock: %w", err)
	}

	if s.schema != "" {
		quotedSchema := quoteIdent(s.schema)
		if _, err := tx.ExecContext(ctx, fmt.Sprintf("CREATE SCHEMA IF NOT EXISTS %s", quotedSchema)); err != nil {
			return fmt.Errorf("postgres: create schema %s: %w", s.schema, err)
		}
	}

	ledger := s.tableName("outbox_schema_migrations")
	if _, err := tx.ExecContext(ctx, fmt.Sprintf(
		"CREATE TABLE IF NOT EXISTS %s (name VARCHAR(255) PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW())", ledger)); err != nil {
		return fmt.Errorf("postgres: create migrations ledger: %w", err)
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".sql") {
			continue
		}
		applied, err := s.migrationApplied(ctx, tx, ledger, entry.Name())
		if err != nil {
			return err
		}
		if applied {
			continue
		}
		raw, err := fs.ReadFile(migrations.PostgresFS, "postgres/"+entry.Name())
		if err != nil {
			return fmt.Errorf("postgres: read migration %s: %w", entry.Name(), err)
		}
		sqlText := s.rewriteSQL(string(raw))
		for _, stmt := range splitSQLStatements(sqlText) {
			if _, err := tx.ExecContext(ctx, stmt); err != nil {
				return fmt.Errorf("postgres: apply migration %s: %w", entry.Name(), err)
			}
		}
		if _, err := tx.ExecContext(ctx, fmt.Sprintf(
			"INSERT INTO %s (name) VALUES ($1) ON CONFLICT (name) DO NOTHING", ledger), entry.Name()); err != nil {
			return fmt.Errorf("postgres: record migration %s: %w", entry.Name(), err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("postgres: commit migrations: %w", err)
	}
	return nil
}

func (s *Store) migrationLockKey() int64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte("vesforge/outbox:" + s.schema + ":" + s.normalizedPrefix()))
	return int64(h.Sum64())
}

func (s *Store) migrationApplied(ctx context.Context, exec core.DBTX, ledger, name string) (bool, error) {
	rows, err := exec.QueryContext(ctx, fmt.Sprintf("SELECT 1 FROM %s WHERE name = $1", ledger), name)
	if err != nil {
		return false, fmt.Errorf("postgres: check migration %s: %w", name, err)
	}
	defer func() { _ = rows.Close() }()
	found := rows.Next()
	if err := rows.Err(); err != nil {
		return false, fmt.Errorf("postgres: check migration %s: %w", name, err)
	}
	return found, nil
}

func (s *Store) txOrDB(ctx context.Context) core.DBTX {
	if s.txExtractor != nil {
		if tx := s.txExtractor(ctx); !core.IsNilDBTX(tx) {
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
	name := quoteIdent(s.normalizedPrefix() + base)
	if s.schema != "" {
		return quoteIdent(s.schema) + "." + name
	}
	return name
}

func (s *Store) qualifiedIndexName(base string) string {
	if s.schema != "" {
		return quoteIdent(s.schema) + "." + s.indexName(base)
	}
	return s.indexName(base)
}

func (s *Store) indexName(base string) string {
	return quoteIdent(s.normalizedPrefix() + base)
}

func quoteIdent(ident string) string {
	return `"` + strings.ReplaceAll(ident, `"`, `""`) + `"`
}

func (s *Store) rewriteSQL(sqlText string) string {
	replacer := strings.NewReplacer(
		"ON outbox_messages ", "ON "+s.tableName("outbox_messages")+" ",
		"ON inbox_messages ", "ON "+s.tableName("inbox_messages")+" ",
		"ON idempotency_keys ", "ON "+s.tableName("idempotency_keys")+" ",
		"EXISTS outbox_messages ", "EXISTS "+s.tableName("outbox_messages")+" ",
		"EXISTS inbox_messages ", "EXISTS "+s.tableName("inbox_messages")+" ",
		"EXISTS idempotency_keys ", "EXISTS "+s.tableName("idempotency_keys")+" ",
		"DROP INDEX IF EXISTS idx_outbox_messages_poll", "DROP INDEX IF EXISTS "+s.qualifiedIndexName("idx_outbox_messages_poll"),
		"idx_outbox_messages_poll", s.indexName("idx_outbox_messages_poll"),
		"idx_outbox_messages_lease", s.indexName("idx_outbox_messages_lease"),
		"idx_outbox_messages_published_at", s.indexName("idx_outbox_messages_published_at"),
		"idx_outbox_messages_dead_created_at", s.indexName("idx_outbox_messages_dead_created_at"),
		"idx_inbox_messages_expires_at", s.indexName("idx_inbox_messages_expires_at"),
		"idx_idempotency_keys_expires_at", s.indexName("idx_idempotency_keys_expires_at"),
	)
	return replacer.Replace(sqlText)
}

// splitSQLStatements splits PostgreSQL SQL on top-level semicolons, ignoring
// semicolons inside single/double-quoted literals, dollar-quoted blocks,
// line comments (--), and block comments (/* ... */).
func splitSQLStatements(sqlText string) []string {
	var stmts []string
	var buf strings.Builder
	n := len(sqlText)

	for i := 0; i < n; {
		ch := sqlText[i]

		// Line comment: -- ...\n
		if ch == '-' && i+1 < n && sqlText[i+1] == '-' {
			start := i
			i += 2
			for i < n && sqlText[i] != '\n' {
				i++
			}
			buf.WriteString(sqlText[start:i])
			continue
		}

		// Block comment: /* ... */ (Postgres supports nesting)
		if ch == '/' && i+1 < n && sqlText[i+1] == '*' {
			start := i
			depth := 1
			i += 2
			for i < n && depth > 0 {
				if sqlText[i] == '/' && i+1 < n && sqlText[i+1] == '*' {
					depth++
					i += 2
				} else if sqlText[i] == '*' && i+1 < n && sqlText[i+1] == '/' {
					depth--
					i += 2
				} else {
					i++
				}
			}
			buf.WriteString(sqlText[start:i])
			continue
		}

		// Single-quoted string literal ('...' with '' escape)
		if ch == '\'' {
			start := i
			i++
			for i < n {
				if sqlText[i] == '\'' {
					i++
					if i < n && sqlText[i] == '\'' {
						i++
						continue
					}
					break
				}
				i++
			}
			buf.WriteString(sqlText[start:i])
			continue
		}

		// Double-quoted identifier ("..." with "" escape)
		if ch == '"' {
			start := i
			i++
			for i < n {
				if sqlText[i] == '"' {
					i++
					if i < n && sqlText[i] == '"' {
						i++
						continue
					}
					break
				}
				i++
			}
			buf.WriteString(sqlText[start:i])
			continue
		}

		// Dollar-quoted string: $$...$$ or $tag$...$tag$
		if ch == '$' {
			if tag, ok := matchDollarTag(sqlText[i:]); ok {
				endIdx := strings.Index(sqlText[i+len(tag):], tag)
				if endIdx >= 0 {
					end := i + len(tag) + endIdx + len(tag)
					buf.WriteString(sqlText[i:end])
					i = end
					continue
				}
			}
		}

		if ch == ';' {
			if stmt := strings.TrimSpace(buf.String()); hasSQLToken(stmt) {
				stmts = append(stmts, stmt)
			}
			buf.Reset()
			i++
			continue
		}

		buf.WriteByte(ch)
		i++
	}

	if stmt := strings.TrimSpace(buf.String()); hasSQLToken(stmt) {
		stmts = append(stmts, stmt)
	}
	return stmts
}

func matchDollarTag(s string) (string, bool) {
	if len(s) < 2 || s[0] != '$' {
		return "", false
	}
	for i := 1; i < len(s); i++ {
		c := s[i]
		if c == '$' {
			return s[:i+1], true
		}
		isLetter := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
		isDigit := c >= '0' && c <= '9'
		if i == 1 && !isLetter {
			return "", false
		}
		if !isLetter && !isDigit {
			return "", false
		}
	}
	return "", false
}

func hasSQLToken(s string) bool {
	n := len(s)
	for i := 0; i < n; {
		ch := s[i]
		if ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r' {
			i++
			continue
		}
		if ch == '-' && i+1 < n && s[i+1] == '-' {
			i += 2
			for i < n && s[i] != '\n' {
				i++
			}
			continue
		}
		if ch == '/' && i+1 < n && s[i+1] == '*' {
			depth := 1
			i += 2
			for i < n && depth > 0 {
				if s[i] == '/' && i+1 < n && s[i+1] == '*' {
					depth++
					i += 2
				} else if s[i] == '*' && i+1 < n && s[i+1] == '/' {
					depth--
					i += 2
				} else {
					i++
				}
			}
			continue
		}
		return true
	}
	return false
}
