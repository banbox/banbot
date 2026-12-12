package orm

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/banbox/banexg/log"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

// Several banbot processes (parallel back-tests, a bot next to a spider) start against one database, and each
// runs the schema setup. The setup is serialized between them:
//   - PostgreSQL/TimescaleDB: a session advisory lock of the database, held for the whole setup;
//   - QuestDB: an exclusive file lease in the storage's process-lock root (QuestDB has no server-side lock,
//     so only processes of one host are serialized), and the version markers are waited for before the lease
//     is released because the next process reads them through the asynchronous WAL.

// pgSchemaLockKey is the pg_advisory_lock key of the schema setup ("banbot" + 1). Advisory locks are scoped to
// the database, so setups of different databases never wait for each other.
const pgSchemaLockKey int64 = 0x62616e626f740001

// pgSchemaLockUnlockTimeout bounds the explicit unlock; a session that cannot unlock is closed instead.
const pgSchemaLockUnlockTimeout = 5 * time.Second

// pgLockSession is one database session that holds the schema advisory lock.
type pgLockSession interface {
	Exec(ctx context.Context, sql string, args ...any) error
	QueryBool(ctx context.Context, sql string, args ...any) (bool, error)
	// Release returns the session; destroy closes it instead, which makes the server drop its advisory locks.
	Release(destroy bool)
}

type pgxLockSession struct{ conn *pgxpool.Conn }

func (s pgxLockSession) Exec(ctx context.Context, sql string, args ...any) error {
	_, err := s.conn.Exec(ctx, sql, args...)
	return err
}

func (s pgxLockSession) QueryBool(ctx context.Context, sql string, args ...any) (bool, error) {
	var ok bool
	err := s.conn.QueryRow(ctx, sql, args...).Scan(&ok)
	return ok, err
}

func (s pgxLockSession) Release(destroy bool) {
	if destroy {
		// a hijacked connection never returns to the pool: closing it ends the session and its locks
		_ = s.conn.Hijack().Close(context.Background())
		return
	}
	s.conn.Release()
}

// withPgSchemaLock runs fn while this process holds the schema advisory lock of the database behind pool.
// The lock lives on its own connection, so fn may use the pool freely; a pool of a single connection cannot
// spare one and runs fn unlocked.
func withPgSchemaLock(ctx context.Context, pool *pgxpool.Pool, fn func() error) error {
	if pool == nil {
		return errors.New("database is not initialized")
	}
	if pool.Config().MaxConns < 2 {
		log.Warn("database pool has a single connection: schema setup runs without the cross-process lock")
		return fn()
	}
	return withPgSchemaLockSession(ctx, func(ctx context.Context) (pgLockSession, error) {
		conn, err := pool.Acquire(ctx)
		if err != nil {
			return nil, err
		}
		return pgxLockSession{conn: conn}, nil
	}, fn)
}

func withPgSchemaLockSession(ctx context.Context, open func(context.Context) (pgLockSession, error), fn func() error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	session, err := open(ctx)
	if err != nil {
		return fmt.Errorf("acquire schema lock connection: %w", err)
	}
	locked, err := session.QueryBool(ctx, `SELECT pg_try_advisory_lock($1)`, pgSchemaLockKey)
	if err == nil && !locked {
		log.Info("waiting for the schema setup of another process on this database ...")
		err = session.Exec(ctx, `SELECT pg_advisory_lock($1)`, pgSchemaLockKey)
	}
	if err != nil {
		// the lock state of the session is unknown (a cancelled wait may still be granted): end the session
		session.Release(true)
		return fmt.Errorf("acquire schema lock: %w", err)
	}
	defer func() {
		// the caller's context may be cancelled already; the lock must go either way
		unlockCtx, cancel := context.WithTimeout(context.Background(), pgSchemaLockUnlockTimeout)
		defer cancel()
		unlocked, err := session.QueryBool(unlockCtx, `SELECT pg_advisory_unlock($1)`, pgSchemaLockKey)
		if err != nil || !unlocked {
			log.Warn("release schema lock failed: closing its session", zap.Error(err))
			session.Release(true)
			return
		}
		session.Release(false)
	}()
	return fn()
}

// questSchemaLockName is the lease file (<root>/<name>.lock) of the QuestDB schema setup.
const questSchemaLockName = "schema_setup"

// lockQuestSchemaSetup takes the exclusive cross-process lease of the QuestDB schema setup at root. An empty
// root (no storage identity) has no lease.
func lockQuestSchemaSetup(ctx context.Context, root string) (func(), error) {
	release, err := acquireCompactProcessExclusiveLock(ctx, root, questSchemaLockName)
	if err != nil {
		return nil, fmt.Errorf("acquire questdb schema setup lease: %w", err)
	}
	return func() {
		if err := release(); err != nil {
			log.Error("release questdb schema setup lease failed", zap.Error(err))
		}
	}, nil
}

// questRowQuerier is the read side the schema version probe needs.
type questRowQuerier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// waitQuestSchemaVersionVisible waits until the version markers written by this setup can be read. They are
// WAL rows: a process that starts right after this one would otherwise read an older max(version) and apply
// the same migrations again. A timeout is an error and keeps the markers; the next start reads them.
func waitQuestSchemaVersionVisible(ctx context.Context, db questRowQuerier, version int64) error {
	var seen int64
	ok, err := compactWaitForCondition(ctx, compactVerifyTimeout, compactVerifyPollInterval, func() (bool, error) {
		var cur *int64
		if err := db.QueryRow(ctx, `select max(version) from schema_migrations`).Scan(&cur); err != nil {
			return false, err
		}
		if cur != nil {
			seen = *cur
		}
		return seen >= version, nil
	})
	if err != nil {
		return fmt.Errorf("wait for schema version %d: %w", version, err)
	}
	if !ok {
		return fmt.Errorf("schema version %d is not visible after %s (visible: %d); the WAL of schema_migrations may be lagging or suspended",
			version, compactVerifyTimeout, seen)
	}
	return nil
}
