package execution

import (
	"context"
	"database/sql"
	"errors"
)

// storeTxn is the commit boundary of execution records: the typed repository of one transaction plus the
// Book posting session of the event in progress. SQLite and memory own their commit mechanics (Store.commit).
type storeTxn struct {
	repo repository
	ctx  context.Context
	bk   bookSession
}

// readRecord retains the serialized, allocation-consistent view used by Order
// without adding a SQLite transaction to this previously direct read path.
func (s *Store) readRecord(ctx context.Context, fn func(*storeTxn) error) error {
	if scope, ok := ctx.Value(storeTxContextKey{}).(scopedStoreTx); ok {
		if scope.store != s {
			return errors.New("execution: transaction belongs to another account store")
		}
		return fn(scope.tx)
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
	if s.memory != nil {
		repo = &memRepo{memory: s.memory, ctx: ctx, account: s.accountID}
	} else {
		repo = newSQLRepo(ctx, nil, s.stmts, s.accountID)
	}
	if err := fn(&storeTxn{ctx: ctx, repo: repo}); err != nil {
		return err
	}
	return ctx.Err()
}

func (s *Store) commit(ctx context.Context, fn func(*storeTxn) error) error {
	if scope, ok := ctx.Value(storeTxContextKey{}).(scopedStoreTx); ok {
		if scope.store != s {
			return errors.New("execution: transaction belongs to another account store")
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		return fn(scope.tx)
	}
	if s.memory == nil {
		return s.transaction(ctx, func(tx *sql.Tx) error {
			return fn(&storeTxn{ctx: ctx, repo: newSQLRepo(ctx, tx, s.stmts, s.accountID)})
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
	mem := &memRepo{memory: s.memory, ctx: ctx, account: s.accountID}
	tx := &storeTxn{ctx: ctx, repo: mem}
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
	s.memory.version++
	s.memory.evictHistory()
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
