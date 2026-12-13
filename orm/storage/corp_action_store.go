package storage

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5"
)

// Corporate actions are stored per instrument under the logical key (sid, ex time, type).
//
// QuestDB: corp_action_q is append-only. Every save or removal writes a new version of the key (ts = reserved
// metadata version), reads take the newest version with LATEST BY and drop tombstones. The table is never
// compacted: it holds a few rows per instrument and year, and the old versions are the record of what a vendor
// restated, which is what explains a stored adjustment factor that no longer matches the actions.
//
// TimescaleDB/PostgreSQL: corp_action has one row per key, written inside a transaction; a removed action keeps
// its row with is_deleted = true.
const (
	CorpActionTableQ  = "corp_action_q"
	CorpActionTablePg = "corp_action"
)

// inPgTx runs fn in a transaction of the query's connection (a savepoint when the handle is already inside a
// transaction). A handle that cannot begin one, such as a test double, runs fn directly.
func (q *Queries) inPgTx(ctx context.Context, fn func(tx *Queries) error) error {
	if _, ok := q.DB.(DbBeginner); !ok {
		return fn(q)
	}
	tx, txq, err := q.Begin(ctx)
	if err != nil {
		return err
	}
	if err := fn(txq); err != nil {
		_ = tx.Rollback(ctx)
		return err
	}
	return tx.Commit(ctx)
}

// waitForQuestWalApplied waits until every committed WAL transaction of a versioned table is applied, so the
// following read plans from all rows written before it. A suspended table or a timeout is an error: the caller
// must not plan from a possibly stale read.
func WaitForQuestWalApplied(ctx context.Context, q *Queries, table, what string) error {
	ok, err := q.WaitRead(ctx, func() (bool, error) {
		_, applied, suspended, err := QueryCompactWalFallback(ctx, q.DB, table)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return false, fmt.Errorf("questdb table %s is not a WAL table or does not exist", table)
			}
			return false, err
		}
		if suspended {
			return false, fmt.Errorf("questdb WAL is suspended: table=%s", table)
		}
		return applied, nil
	})
	if err != nil {
		return err
	}
	if !ok {
		return errs.NewMsg(core.ErrDbReadFail, "questdb WAL not applied before timeout: table=%s %s", table, what)
	}
	return nil
}

// waitForQuestSidVersionVisible waits until the version written last for an instrument can be read back.
func waitForQuestSidVersionVisible(ctx context.Context, q *Queries, table string, sid int32, want time.Time) error {
	return WaitForQuestTimestampVisible(ctx, q, "SELECT max(ts) FROM "+table+" WHERE sid = $1", []any{sid}, want,
		func() error {
			return errs.NewMsg(core.ErrDbReadFail, "questdb row version not visible before timeout: table=%s sid=%d", table, sid)
		})
}
