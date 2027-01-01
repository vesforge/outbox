// Package core provides transactional outbox, inbox, and HTTP idempotency primitives.
package core

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
)

// ErrInvalidIdentifier is returned when a SQL schema or table prefix contains unsafe characters.
var ErrInvalidIdentifier = errors.New("outbox: invalid SQL identifier")

// DBTX abstracts query execution across *sql.DB and *sql.Tx.
type DBTX interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// TxExtractor retrieves an active transaction from ctx, returning nil when none is present.
type TxExtractor func(ctx context.Context) DBTX

type txContextKey struct{}

// IsNilDBTX reports whether tx is nil or holds a typed-nil value.
func IsNilDBTX(tx DBTX) bool {
	if tx == nil {
		return true
	}
	rv := reflect.ValueOf(tx)
	switch rv.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return rv.IsNil()
	default:
		return false
	}
}

// WithTx attaches an active database transaction to ctx.
// Passing nil or a typed-nil DBTX clears any transaction previously attached to ctx.
// A nil ctx defaults to context.Background().
func WithTx(ctx context.Context, tx DBTX) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if IsNilDBTX(tx) {
		return context.WithValue(ctx, txContextKey{}, nil)
	}
	return context.WithValue(ctx, txContextKey{}, tx)
}

// TxFromContext retrieves a non-nil transaction attached via WithTx.
func TxFromContext(ctx context.Context) (DBTX, bool) {
	if ctx == nil {
		return nil, false
	}
	tx, ok := ctx.Value(txContextKey{}).(DBTX)
	if !ok || IsNilDBTX(tx) {
		return nil, false
	}
	return tx, true
}

// ValidateSQLIdentifier checks that name is empty or matches [a-zA-Z_][a-zA-Z0-9_]*
// and does not exceed PostgreSQL's 63-byte identifier limit.
func ValidateSQLIdentifier(name string) error {
	if name == "" {
		return nil
	}
	if len(name) > maxSQLIdentifierLen {
		return fmt.Errorf("%w: %q exceeds %d bytes", ErrInvalidIdentifier, name, maxSQLIdentifierLen)
	}
	for i := 0; i < len(name); i++ {
		ch := name[i]
		isLetter := (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || ch == '_'
		isDigit := ch >= '0' && ch <= '9'
		if i == 0 && !isLetter {
			return fmt.Errorf("%w: %q", ErrInvalidIdentifier, name)
		}
		if !isLetter && !isDigit {
			return fmt.Errorf("%w: %q", ErrInvalidIdentifier, name)
		}
	}
	return nil
}

const (
	maxSQLIdentifierLen = 63
	maxTablePrefixLen   = 20
)

// ValidateTablePrefix validates a table prefix so prefix + "_" + the longest
// built-in index name remains within the 63-byte SQL identifier limit.
func ValidateTablePrefix(prefix string) error {
	if err := ValidateSQLIdentifier(prefix); err != nil {
		return err
	}
	if len(prefix) > maxTablePrefixLen {
		return fmt.Errorf("%w: table prefix %q exceeds %d bytes", ErrInvalidIdentifier, prefix, maxTablePrefixLen)
	}
	return nil
}
