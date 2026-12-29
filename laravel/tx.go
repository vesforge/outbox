package outbox

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"go.laravel.com/db"

	"github.com/vesforge/outbox/core"
	"github.com/vesforge/outbox/store/mysql"
	"github.com/vesforge/outbox/store/postgres"
)

var (
	// ErrUnsupportedDialect is returned when the configured database dialect
	// is not supported by vesforge/outbox (supported: postgres, mysql, mariadb).
	ErrUnsupportedDialect = errors.New("outbox/laravel: unsupported database dialect")

	// ErrDatabaseUnavailable is returned when ctx does not carry a usable database connection.
	ErrDatabaseUnavailable = errors.New("outbox/laravel: database connection is unavailable")
)

// Stores bundles dialect-matched outbox, inbox, and idempotency stores.
type Stores struct {
	outbox      core.OutboxStore
	inbox       core.InboxStore
	idempotency core.IdempotencyStore
}

// Outbox returns the core.OutboxStore handle.
func (s *Stores) Outbox() core.OutboxStore { return s.outbox }

// Inbox returns the core.InboxStore handle.
func (s *Stores) Inbox() core.InboxStore { return s.inbox }

// Idempotency returns the core.IdempotencyStore handle.
func (s *Stores) Idempotency() core.IdempotencyStore { return s.idempotency }

func resolveDB(ctx context.Context, connection string) *db.DB {
	if connection != "" {
		return db.From(db.Connection(ctx, connection))
	}
	return db.From(ctx)
}

func safeResolveDB(ctx context.Context, connection string) (conn *db.DB, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			conn = nil
			err = fmt.Errorf("%w: %v", ErrDatabaseUnavailable, recovered)
		}
	}()
	conn = resolveDB(ctx, connection)
	if conn == nil || conn.Pool() == nil {
		return nil, ErrDatabaseUnavailable
	}
	return conn, nil
}

func isTransactionHandle(ctx context.Context, conn *db.DB) bool {
	if conn == nil {
		return false
	}
	if conn.InTransaction() {
		return true
	}
	return db.From(db.Outside(conn.Context(ctx))) != conn
}

// TxExtractor returns a core.TxExtractor that reads the active transaction from
// go.laravel.com/db contexts. When ctx carries no active transaction or database
// handle, it returns nil so the store falls back to its underlying *sql.DB pool.
//
// Passing an empty connection binds to whichever active transaction is on ctx
// (including transactions wrapped with (*db.DB).AsCommitted such as
// laraveltest.RefreshDatabase). Callers mixing multiple database connections
// should prefer StoresFromContext, which scopes transaction extraction to the
// resolved connection pool.
func TxExtractor(connection string) core.TxExtractor {
	return func(ctx context.Context) core.DBTX {
		if tx, ok := core.TxFromContext(ctx); ok {
			return tx
		}
		conn, err := safeResolveDB(ctx, connection)
		if err != nil || conn == nil || !isTransactionHandle(ctx, conn) {
			return nil
		}
		return conn
	}
}

// StoresFromContext builds a dialect-matched Stores bundle from the
// go.laravel.com/db connection in ctx. The internal transaction extractor is
// bound to the resolved connection pool so a transaction opened on a different
// named connection never leaks into these stores, while still recognizing
// (*db.DB).AsCommitted test transactions where db.InTransaction(ctx) is false.
func StoresFromContext(ctx context.Context, cfg Config) (*Stores, error) {
	baseConn, err := safeResolveDB(ctx, cfg.Connection)
	if err != nil {
		return nil, err
	}

	basePool := baseConn.Pool()
	extractor := func(callCtx context.Context) core.DBTX {
		if tx, ok := core.TxFromContext(callCtx); ok {
			return tx
		}
		callConn, err := safeResolveDB(callCtx, cfg.Connection)
		if err != nil || callConn == nil || !isTransactionHandle(callCtx, callConn) {
			return nil
		}
		if callConn.Pool() != basePool {
			return nil
		}
		return callConn
	}

	switch baseConn.Dialect() {
	case db.Postgres:
		opts := []postgres.Option{
			postgres.WithTxExtractor(extractor),
		}
		if cfg.Schema != "" {
			opts = append(opts, postgres.WithSchema(cfg.Schema))
		}
		if cfg.TablePrefix != "" {
			opts = append(opts, postgres.WithTablePrefix(cfg.TablePrefix))
		}
		st, err := postgres.New(baseConn.Pool(), opts...)
		if err != nil {
			return nil, err
		}
		return &Stores{
			outbox:      st.Outbox(),
			inbox:       st.Inbox(),
			idempotency: st.Idempotency(),
		}, nil

	case db.MySQL, db.MariaDB:
		if err := core.ValidateSQLIdentifier(cfg.Schema); err != nil {
			return nil, err
		}
		opts := []mysql.Option{
			mysql.WithTxExtractor(extractor),
		}
		if cfg.TablePrefix != "" {
			opts = append(opts, mysql.WithTablePrefix(cfg.TablePrefix))
		}
		st, err := mysql.New(baseConn.Pool(), opts...)
		if err != nil {
			return nil, err
		}
		return &Stores{
			outbox:      st.Outbox(),
			inbox:       st.Inbox(),
			idempotency: st.Idempotency(),
		}, nil

	default:
		return nil, fmt.Errorf("%w: %v", ErrUnsupportedDialect, baseConn.Dialect())
	}
}

type idempotencyCacheKey struct {
	pool                       any
	connection, schema, prefix string
}

var idempotencyStoreCache sync.Map // idempotencyCacheKey -> core.IdempotencyStore

// cachedIdempotencyStore resolves the idempotency store for the request's
// connection pool, building the dialect stores once per (pool, config) instead
// of on every request. Stores keep no per-request state: transaction extraction
// is resolved from the call context.
func cachedIdempotencyStore(ctx context.Context, cfg Config) (core.IdempotencyStore, error) {
	conn, err := safeResolveDB(ctx, cfg.Connection)
	if err != nil {
		return nil, err
	}
	key := idempotencyCacheKey{pool: conn.Pool(), connection: cfg.Connection, schema: cfg.Schema, prefix: cfg.TablePrefix}
	if v, ok := idempotencyStoreCache.Load(key); ok {
		return v.(core.IdempotencyStore), nil
	}
	stores, err := StoresFromContext(ctx, cfg)
	if err != nil {
		return nil, err
	}
	v, _ := idempotencyStoreCache.LoadOrStore(key, stores.Idempotency())
	return v.(core.IdempotencyStore), nil
}

func migrateFromContext(ctx context.Context, cfg Config) error {
	conn, err := safeResolveDB(ctx, cfg.Connection)
	if err != nil {
		return err
	}
	switch conn.Dialect() {
	case db.Postgres:
		var opts []postgres.Option
		if cfg.Schema != "" {
			opts = append(opts, postgres.WithSchema(cfg.Schema))
		}
		if cfg.TablePrefix != "" {
			opts = append(opts, postgres.WithTablePrefix(cfg.TablePrefix))
		}
		st, err := postgres.New(conn.Pool(), opts...)
		if err != nil {
			return err
		}
		return st.Migrate(ctx)

	case db.MySQL, db.MariaDB:
		if err := core.ValidateSQLIdentifier(cfg.Schema); err != nil {
			return err
		}
		var opts []mysql.Option
		if cfg.TablePrefix != "" {
			opts = append(opts, mysql.WithTablePrefix(cfg.TablePrefix))
		}
		st, err := mysql.New(conn.Pool(), opts...)
		if err != nil {
			return err
		}
		return st.Migrate(ctx)

	default:
		return fmt.Errorf("%w: %v", ErrUnsupportedDialect, conn.Dialect())
	}
}
