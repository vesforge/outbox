// Package mysql implements core.OutboxStore, core.InboxStore, and
// core.IdempotencyStore for MySQL 8.0+ and MariaDB 10.6+ using database/sql.
//
// Connections must include parseTime=true and loc=UTC in the DSN, for example:
//
//	user:pass@tcp(127.0.0.1:3306)/app?parseTime=true&loc=UTC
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

// WithTablePrefix prepends a prefix to all table and index names.
// A trailing underscore is added automatically when omitted.
// Maximum prefix length is 20 bytes so index names stay within 63 bytes.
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

// Store provides MySQL 8.0+ / MariaDB 10.6+ backed implementations of
// core.OutboxStore, core.InboxStore, and core.IdempotencyStore using database/sql.
//
// Ensure your DSN includes ?parseTime=true&loc=UTC.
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
	if err := core.ValidateTablePrefix(s.tablePrefix); err != nil {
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
		for _, stmt := range splitSQLStatements(sqlText) {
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
	return quoteIdent(s.normalizedPrefix() + base)
}

func (s *Store) indexName(base string) string {
	return quoteIdent(s.normalizedPrefix() + base)
}

func quoteIdent(ident string) string {
	return "`" + strings.ReplaceAll(ident, "`", "``") + "`"
}

func (s *Store) rewriteSQL(sqlText string) string {
	replacer := strings.NewReplacer(
		"EXISTS outbox_messages ", "EXISTS "+s.tableName("outbox_messages")+" ",
		"EXISTS inbox_messages ", "EXISTS "+s.tableName("inbox_messages")+" ",
		"EXISTS idempotency_keys ", "EXISTS "+s.tableName("idempotency_keys")+" ",
		"idx_outbox_messages_poll", s.indexName("idx_outbox_messages_poll"),
		"idx_outbox_messages_lease", s.indexName("idx_outbox_messages_lease"),
		"idx_outbox_messages_published_at", s.indexName("idx_outbox_messages_published_at"),
		"idx_inbox_messages_expires_at", s.indexName("idx_inbox_messages_expires_at"),
		"idx_idempotency_keys_expires_at", s.indexName("idx_idempotency_keys_expires_at"),
	)
	return replacer.Replace(sqlText)
}

func isDuplicateKeyError(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "Error 1062") ||
		strings.Contains(msg, "SQLSTATE 23000") ||
		strings.Contains(msg, "(23000)") ||
		strings.Contains(msg, "Duplicate entry")
}

// splitSQLStatements splits MySQL SQL on top-level semicolons, ignoring
// semicolons inside single/double/backtick-quoted literals, line comments
// (-- or #), and block comments (/* ... */).
func splitSQLStatements(sqlText string) []string {
	var stmts []string
	var buf strings.Builder
	n := len(sqlText)

	for i := 0; i < n; {
		ch := sqlText[i]

		// Line comment: -- ...\n (in MySQL requires whitespace/control after -- or EOF)
		if ch == '-' && i+1 < n && sqlText[i+1] == '-' && (i+2 >= n || sqlText[i+2] == ' ' || sqlText[i+2] == '\t' || sqlText[i+2] == '\n' || sqlText[i+2] == '\r') {
			start := i
			i += 2
			for i < n && sqlText[i] != '\n' {
				i++
			}
			buf.WriteString(sqlText[start:i])
			continue
		}

		// Hash line comment: # ...\n
		if ch == '#' {
			start := i
			i++
			for i < n && sqlText[i] != '\n' {
				i++
			}
			buf.WriteString(sqlText[start:i])
			continue
		}

		// Block comment: /* ... */
		if ch == '/' && i+1 < n && sqlText[i+1] == '*' {
			start := i
			i += 2
			for i < n {
				if sqlText[i] == '*' && i+1 < n && sqlText[i+1] == '/' {
					i += 2
					break
				}
				i++
			}
			buf.WriteString(sqlText[start:i])
			continue
		}

		// Single- or double-quoted string literal (supports backslash escapes and doubled quotes)
		if ch == '\'' || ch == '"' {
			quote := ch
			start := i
			i++
			for i < n {
				if sqlText[i] == '\\' && i+1 < n {
					i += 2
					continue
				}
				if sqlText[i] == quote {
					i++
					if i < n && sqlText[i] == quote {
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

		// Backtick-quoted identifier (`...` with `` escape)
		if ch == '`' {
			start := i
			i++
			for i < n {
				if sqlText[i] == '`' {
					i++
					if i < n && sqlText[i] == '`' {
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

func hasSQLToken(s string) bool {
	n := len(s)
	for i := 0; i < n; {
		ch := s[i]
		if ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r' {
			i++
			continue
		}
		if ch == '-' && i+1 < n && s[i+1] == '-' && (i+2 >= n || s[i+2] == ' ' || s[i+2] == '\t' || s[i+2] == '\n' || s[i+2] == '\r') {
			i += 2
			for i < n && s[i] != '\n' {
				i++
			}
			continue
		}
		if ch == '#' {
			i++
			for i < n && s[i] != '\n' {
				i++
			}
			continue
		}
		if ch == '/' && i+1 < n && s[i+1] == '*' {
			i += 2
			for i < n {
				if s[i] == '*' && i+1 < n && s[i+1] == '/' {
					i += 2
					break
				}
				i++
			}
			continue
		}
		return true
	}
	return false
}
