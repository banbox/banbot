package store

import (
	"context"
	"database/sql"
	"errors"
)


// storeTxn is the commit boundary of execution records: the typed repository of one transaction plus the
// Book posting session of the event in progress. SQLite and memory own their commit mechanics (Store.commit).
type StoreTxn struct {
	Repo repository `json:"-"`
	ctx  context.Context
	bk   bookSession
}


// readRecord retains the serialized, allocation-consistent view used by Order
// without adding a SQLite transaction to this previously direct read path.
func (s *Store) ReadRecord(ctx context.Context, fn func(*StoreTxn) error) error {
	if scope, ok := ctx.Value(StoreTxContextKey{}).(ScopedStoreTx); ok {
		if scope.Store != s {
			return errors.New("execution: transaction belongs to another account store")
		}
		return fn(scope.Tx)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errors.New("execution: store closed")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var repo repository
	if s.Memory != nil {
		repo = &memRepo{memory: s.Memory, ctx: ctx, account: s.AccountID}
	} else {
		repo = newSQLRepo(ctx, nil, s.stmts, s.AccountID)
	}
	if err := fn(&StoreTxn{ctx: ctx, Repo: repo}); err != nil {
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
			return fn(&StoreTxn{ctx: ctx, Repo: newSQLRepo(ctx, tx, s.stmts, s.AccountID)})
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
