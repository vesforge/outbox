package outbox

import (
	"container/list"
	"context"
	"database/sql"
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

	// ErrSchemaUnsupported is returned when Config.Schema is set for a MySQL or MariaDB connection.
	ErrSchemaUnsupported = errors.New("outbox/laravel: Config.Schema is only supported on postgres")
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

func isTransactionHandle(ctx context.Context, conn *db.DB) (isTx bool) {
	if conn == nil {
		return false
	}
	defer func() {
		if recover() != nil {
			isTx = false
		}
	}()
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
		if cfg.Schema != "" {
			return nil, ErrSchemaUnsupported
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

const maxIdempotencyStoreCacheEntries = 64

type idempotencyCacheKey struct {
	pool                       *sql.DB
	connection, schema, prefix string
}

type idempotencyCacheEntry struct {
	key   idempotencyCacheKey
	store core.IdempotencyStore
}

var idempotencyStoreCache = struct {
	mu      sync.Mutex
	entries map[idempotencyCacheKey]*list.Element
	order   list.List
}{}

// cachedIdempotencyStore resolves the idempotency store for the request's
// connection pool, reusing up to maxIdempotencyStoreCacheEntries LRU entries
// so rotated pools and dynamic configs cannot grow memory unboundedly.
func cachedIdempotencyStore(ctx context.Context, cfg Config) (core.IdempotencyStore, error) {
	conn, err := safeResolveDB(ctx, cfg.Connection)
	if err != nil {
		return nil, err
	}
	key := idempotencyCacheKey{pool: conn.Pool(), connection: cfg.Connection, schema: cfg.Schema, prefix: cfg.TablePrefix}

	idempotencyStoreCache.mu.Lock()
	if el, ok := idempotencyStoreCache.entries[key]; ok {
		idempotencyStoreCache.order.MoveToFront(el)
		st := el.Value.(*idempotencyCacheEntry).store
		idempotencyStoreCache.mu.Unlock()
		return st, nil
	}
	idempotencyStoreCache.mu.Unlock()

	stores, err := StoresFromContext(ctx, cfg)
	if err != nil {
		return nil, err
	}
	st := stores.Idempotency()

	idempotencyStoreCache.mu.Lock()
	defer idempotencyStoreCache.mu.Unlock()
	if idempotencyStoreCache.entries == nil {
		idempotencyStoreCache.entries = make(map[idempotencyCacheKey]*list.Element, maxIdempotencyStoreCacheEntries)
	}
	if el, ok := idempotencyStoreCache.entries[key]; ok {
		idempotencyStoreCache.order.MoveToFront(el)
		return el.Value.(*idempotencyCacheEntry).store, nil
	}
	el := idempotencyStoreCache.order.PushFront(&idempotencyCacheEntry{key: key, store: st})
	idempotencyStoreCache.entries[key] = el
	for len(idempotencyStoreCache.entries) > maxIdempotencyStoreCacheEntries {
		oldest := idempotencyStoreCache.order.Back()
		if oldest == nil {
			break
		}
		idempotencyStoreCache.order.Remove(oldest)
		delete(idempotencyStoreCache.entries, oldest.Value.(*idempotencyCacheEntry).key)
	}
	return st, nil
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
		if cfg.Schema != "" {
			return ErrSchemaUnsupported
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
