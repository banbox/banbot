package store

import (
	"context"
	"database/sql"
	"errors"

	"github.com/banbox/banbot/execution/ledger"
)

// storeTxn is the commit boundary of execution records: the typed repository of one transaction plus the
// Book posting session of the event in progress. SQLite and memory own their commit mechanics (Store.commit).
type StoreTxn struct {
	Repo repository `json:"-"`
	ctx  context.Context
	bk   bookSession
	// defs caches the decoded frozen order definitions this transaction has read: a definition is immutable, and a
	// fill touches the same order several times (fill, state event, booking). The cache dies with the transaction.
	defs map[string]ledger.OrderIntent
}

// ReadRecord runs a read-only callback on a consistent view of the account records. A durable store serves it
// from the read pool: one WAL snapshot transaction on a read-only connection, concurrent with the writer and
// with other readers, never blocked behind the Store mutex. A memory store reads under its mutex.
// Inside Atomically it joins the enclosing transaction and therefore sees its uncommitted writes.
func (s *Store) ReadRecord(ctx context.Context, fn func(*StoreTxn) error) error {
	if scope, ok := ctx.Value(StoreTxContextKey{}).(ScopedStoreTx); ok {
		if scope.Store != s {
			return errors.New("execution: transaction belongs to another account store")
		}
		return fn(scope.Tx)
	}
	if s.Memory == nil {
		return s.readSnapshot(ctx, fn)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errors.New("execution: store closed")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	repo := &memRepo{memory: s.Memory, ctx: ctx, account: s.AccountID}
	if err := fn(&StoreTxn{ctx: ctx, Repo: repo}); err != nil {
		return err
	}
	return ctx.Err()
}

// readSnapshot is the durable read view: a read-only deferred transaction on the read pool sees the last
// committed state as of its first statement, however long the writer's transaction stays open.
func (s *Store) readSnapshot(ctx context.Context, fn func(*StoreTxn) error) error {
	s.life.RLock()
	if s.readClosed.Load() || s.readDb == nil {
		s.life.RUnlock()
		return errors.New("execution: store closed")
	}
	defer s.life.RUnlock()
	err := s.readLocked(ctx, fn)
	s.readStmts.fill(ctx) // statements first met inside a transaction are prepared once its connection is free
	return err
}

func (s *Store) readLocked(ctx context.Context, fn func(*StoreTxn) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	tx, err := s.readDb.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return canceledRead(ctx, err)
	}
	defer tx.Rollback()
	if err := fn(&StoreTxn{ctx: ctx, Repo: newSQLRepo(ctx, tx, s.readStmts, s.AccountID)}); err != nil {
		return err
	}
	return ctx.Err()
}

func (s *Store) Commit(ctx context.Context, fn func(*StoreTxn) error) error {
	if scope, ok := ctx.Value(StoreTxContextKey{}).(ScopedStoreTx); ok {
		if scope.Store != s {
			return errors.New("execution: transaction belongs to another account store")
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		return fn(scope.Tx)
	}
	if s.Memory == nil {
		return s.Transaction(ctx, func(tx *sql.Tx) error {
			repo := newSQLRepo(ctx, tx, s.stmts, s.AccountID)
			repo.buffered = true
			if err := fn(&StoreTxn{ctx: ctx, Repo: repo}); err != nil {
				return err
			}
			return repo.flush() // the deferred writes belong to the transaction that COMMIT makes durable
		})
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errors.New("execution: store closed")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	mem := &memRepo{memory: s.Memory, ctx: ctx, account: s.AccountID}
	tx := &StoreTxn{ctx: ctx, Repo: mem}
	committed := false
	defer func() {
		if !committed {
			for n := len(mem.undo) - 1; n >= 0; n-- {
				mem.undo[n]()
			}
		}
	}()
	if err := fn(tx); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := mem.saveHistory(); err != nil {
		return err
	}
	committed = true
	s.Memory.Version++
	s.Memory.evictHistory()
	return nil
}

// canceledRead reports caller cancellation as such. database/sql closes the
// rows of a transaction as soon as the transaction context is cancelled, so a
// scan racing that close fails with "sql: Rows are closed"; the cancellation is
// the cause and callers match it with errors.Is(err, context.Canceled).
func canceledRead(ctx context.Context, err error) error {
	if cerr := ctx.Err(); cerr != nil && !errors.Is(err, cerr) {
		return errors.Join(cerr, err)
	}
	return err
}
