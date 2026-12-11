package orm

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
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
	corpActionTableQ  = "corp_action_q"
	corpActionTablePg = "corp_action"

	// corpActionBatch bounds one QuestDB INSERT: 8 bound parameters per row.
	corpActionBatch = 1000
)

// corpActionWriteLocks serializes the writers of one instrument's adjustment data (corporate actions and
// factors) of one storage inside this process, so a writer never plans from rows another local writer has
// inserted but QuestDB has not applied.
var corpActionWriteLocks sync.Map // root + "\x00" + table + "\x00" + sid -> *sync.Mutex

func lockAdjustWriter(root, table string, sid int32) func() {
	lock, _ := corpActionWriteLocks.LoadOrStore(fmt.Sprintf("%s\x00%s\x00%d", root, table, sid), &sync.Mutex{})
	lock.(*sync.Mutex).Lock()
	return lock.(*sync.Mutex).Unlock
}

// CorpActionKey identifies a corporate action of an instrument.
type CorpActionKey struct {
	ExMS int64
	Type string
}

// Key returns the logical key of the action inside its instrument.
func (a *CorpAction) Key() CorpActionKey {
	return CorpActionKey{ExMS: a.ExMS, Type: a.Type}
}

// sameFacts reports whether two actions of one key carry the same stored facts.
func (a *CorpAction) sameFacts(b *CorpAction) bool {
	return a.Ratio == b.Ratio && a.Cash == b.Cash && a.Currency == b.Currency && a.PayMS == b.PayMS
}

func (a *CorpAction) validate() error {
	if a == nil {
		return errors.New("corporate action is nil")
	}
	if a.Sid <= 0 || a.ExMS <= 0 {
		return fmt.Errorf("corporate action needs a sid and an ex time: sid=%d ex_ms=%d", a.Sid, a.ExMS)
	}
	switch a.Type {
	case CorpDividend:
		if !(a.Cash > 0) || math.IsInf(a.Cash, 0) {
			return fmt.Errorf("dividend of sid %d at %d needs a positive cash amount, got %v", a.Sid, a.ExMS, a.Cash)
		}
	case CorpSplit:
		if !(a.Ratio > 0) || math.IsInf(a.Ratio, 0) {
			return fmt.Errorf("split of sid %d at %d needs a positive ratio, got %v", a.Sid, a.ExMS, a.Ratio)
		}
	case CorpRights:
		if !(a.Ratio > 0) || math.IsInf(a.Ratio, 0) || !(a.Cash >= 0) || math.IsInf(a.Cash, 0) {
			return fmt.Errorf("rights issue of sid %d at %d needs a positive ratio and a price, got ratio=%v cash=%v",
				a.Sid, a.ExMS, a.Ratio, a.Cash)
		}
	default:
		return fmt.Errorf("unknown corporate action type %q of sid %d at %d", a.Type, a.Sid, a.ExMS)
	}
	return nil
}

type corpActionRow struct {
	CorpAction
	deleted bool
}

// ListCorpActions returns the stored corporate actions of sid with startMS <= ExMS < endMS (endMS <= 0: no upper
// bound), ascending by ex time and type. Removed actions are not returned.
func (q *Queries) ListCorpActions(ctx context.Context, sid int32, startMS, endMS int64) ([]*CorpAction, *errs.Error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if q.isQuestDB() {
		unlock := q.LockCompactTableRead(corpActionTableQ)
		defer unlock()
	}
	rows, err := q.listCorpActionRows(ctx, sid, startMS, endMS)
	if err != nil {
		return nil, NewDbErr(core.ErrDbReadFail, err)
	}
	out := make([]*CorpAction, 0, len(rows))
	for i := range rows {
		if !rows[i].deleted {
			out = append(out, &rows[i].CorpAction)
		}
	}
	return out, nil
}

// listCorpActionRows reads the current row of every key of sid in the range, tombstones included.
func (q *Queries) listCorpActionRows(ctx context.Context, sid int32, startMS, endMS int64) ([]corpActionRow, error) {
	var sqlText string
	args := []any{sid, startMS}
	bound := ""
	if endMS > 0 {
		bound = " AND ex_ms < $3"
		args = append(args, endMS)
	}
	if q.isQuestDB() {
		sqlText = `SELECT ex_ms, type, ratio, cash, currency, pay_ms, is_deleted
FROM (SELECT * FROM ` + corpActionTableQ + `
  LATEST BY sid, ex_ms, type WHERE sid = $1)
WHERE sid = $1 AND ex_ms >= $2` + bound + `
ORDER BY ex_ms, type`
	} else {
		sqlText = `SELECT ex_ms, type, ratio, cash, currency, pay_ms, is_deleted FROM ` + corpActionTablePg + `
WHERE sid = $1 AND ex_ms >= $2` + bound + ` ORDER BY ex_ms, type`
	}
	rows, err := q.db.Query(ctx, sqlText, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []corpActionRow
	for rows.Next() {
		row := corpActionRow{CorpAction: CorpAction{Sid: sid}}
		var typ, currency *string
		var ratio, cash *float64
		var payMS *int64
		var deleted *bool
		if err := rows.Scan(&row.ExMS, &typ, &ratio, &cash, &currency, &payMS, &deleted); err != nil {
			return nil, err
		}
		row.Type, row.Currency = strOrEmpty(typ), strOrEmpty(currency)
		if ratio != nil {
			row.Ratio = *ratio
		}
		if cash != nil {
			row.Cash = *cash
		}
		if payMS != nil {
			row.PayMS = *payMS
		}
		row.deleted = deleted != nil && *deleted
		out = append(out, row)
	}
	return out, rows.Err()
}

// SaveCorpActions upserts corporate actions by (sid, ex time, type) and returns how many rows were written. It
// is idempotent: an action whose stored facts are unchanged is not rewritten, and a removed action that is saved
// again becomes live. Of several items with one key the last wins.
//
// QuestDB: per instrument the diff is planned only after earlier WAL transactions of the table are applied, the
// new versions get reserved, strictly increasing timestamps, and the call returns after the last version can be
// read back. A visibility timeout is a retryable core.ErrDbReadFail: the versions stay written, and a retry finds
// them and writes nothing.
func (q *Queries) SaveCorpActions(ctx context.Context, items []*CorpAction) (int, *errs.Error) {
	if ctx == nil {
		ctx = context.Background()
	}
	bySid := make(map[int32]map[CorpActionKey]*CorpAction)
	for _, item := range items {
		if err := item.validate(); err != nil {
			return 0, errs.New(core.ErrBadConfig, err)
		}
		group := bySid[item.Sid]
		if group == nil {
			group = make(map[CorpActionKey]*CorpAction)
			bySid[item.Sid] = group
		}
		cp := *item
		group[cp.Key()] = &cp
	}
	sids := make([]int32, 0, len(bySid))
	for sid := range bySid {
		sids = append(sids, sid)
	}
	sort.Slice(sids, func(i, j int) bool { return sids[i] < sids[j] })
	written := 0
	for _, sid := range sids {
		n, err := q.writeCorpActions(ctx, sid, func(stored map[CorpActionKey]corpActionRow) []corpActionRow {
			var writes []corpActionRow
			for key, item := range bySid[sid] {
				if old, ok := stored[key]; ok && !old.deleted && old.sameFacts(item) {
					continue
				}
				writes = append(writes, corpActionRow{CorpAction: *item})
			}
			return writes
		})
		written += n
		if err != nil {
			return written, err
		}
	}
	return written, nil
}

// DelCorpActions removes the given actions of sid (a tombstone version on QuestDB, is_deleted on TimescaleDB) and
// returns how many were removed. Keys that are not stored, or already removed, are ignored.
func (q *Queries) DelCorpActions(ctx context.Context, sid int32, keys ...CorpActionKey) (int, *errs.Error) {
	if len(keys) == 0 {
		return 0, nil
	}
	want := make(map[CorpActionKey]bool, len(keys))
	for _, key := range keys {
		want[key] = true
	}
	return q.writeCorpActions(ctx, sid, func(stored map[CorpActionKey]corpActionRow) []corpActionRow {
		var writes []corpActionRow
		for key, row := range stored {
			if want[key] && !row.deleted {
				row.deleted = true
				writes = append(writes, row)
			}
		}
		return writes
	})
}

// PurgeCorpActions removes every action of sid with startMS <= ExMS < endMS (0 = unbounded on that side). It is
// the corporate-action part of deleting an instrument's data.
func (q *Queries) PurgeCorpActions(ctx context.Context, sid int32, startMS, endMS int64) (int, *errs.Error) {
	return q.writeCorpActions(ctx, sid, func(stored map[CorpActionKey]corpActionRow) []corpActionRow {
		var writes []corpActionRow
		for _, row := range stored {
			if !row.deleted && row.ExMS >= startMS && (endMS <= 0 || row.ExMS < endMS) {
				row.deleted = true
				writes = append(writes, row)
			}
		}
		return writes
	})
}

// writeCorpActions runs one read-plan-write cycle for an instrument: plan receives the current row of every key
// (tombstones included) and returns the rows to write.
func (q *Queries) writeCorpActions(ctx context.Context, sid int32, plan func(map[CorpActionKey]corpActionRow) []corpActionRow) (int, *errs.Error) {
	if ctx == nil {
		ctx = context.Background()
	}
	questDB := q.isQuestDB()
	table := corpActionTablePg
	if questDB {
		table = corpActionTableQ
	}
	defer lockAdjustWriter(q.processLockRoot(), table, sid)()
	if questDB {
		unlock := q.LockCompactTableRead(table)
		defer unlock()
		if err := waitForQuestWalApplied(ctx, q, table, fmt.Sprintf("sid=%d", sid)); err != nil {
			return 0, NewDbErr(core.ErrDbReadFail, err)
		}
	}
	rows, err := q.listCorpActionRows(ctx, sid, 0, 0)
	if err != nil {
		return 0, NewDbErr(core.ErrDbReadFail, err)
	}
	stored := make(map[CorpActionKey]corpActionRow, len(rows))
	for _, row := range rows {
		stored[row.Key()] = row
	}
	writes := plan(stored)
	if len(writes) == 0 {
		return 0, nil
	}
	sort.Slice(writes, func(i, j int) bool {
		if writes[i].ExMS != writes[j].ExMS {
			return writes[i].ExMS < writes[j].ExMS
		}
		return writes[i].Type < writes[j].Type
	})
	if !questDB {
		if err := q.saveCorpActionsPg(ctx, sid, writes); err != nil {
			return 0, NewDbErr(core.ErrDbExecFail, err)
		}
		return len(writes), nil
	}
	first, err := q.reserveMetadataVersions(ctx, table, len(writes), time.Time{})
	if err != nil {
		return 0, NewDbErr(core.ErrDbExecFail, err)
	}
	var last time.Time
	for off := 0; off < len(writes); off += corpActionBatch {
		batch := writes[off:min(off+corpActionBatch, len(writes))]
		var values strings.Builder
		args := make([]any, 0, len(batch)*8)
		for i, row := range batch {
			last = first.Add(time.Duration(off+i) * time.Microsecond)
			if i > 0 {
				values.WriteByte(',')
			}
			p := i*8 + 1
			// Booleans are written as literals, like the other metadata tables do.
			fmt.Fprintf(&values, "($%d,$%d,$%d,$%d,$%d,$%d,$%d,$%d,%s)", p, p+1, p+2, p+3, p+4, p+5, p+6, p+7, boolLit(row.deleted))
			args = append(args, last, sid, row.ExMS, row.Type, row.Ratio, row.Cash, row.Currency, row.PayMS)
		}
		if _, err := q.db.Exec(ctx, "INSERT INTO "+table+
			" (ts,sid,ex_ms,type,ratio,cash,currency,pay_ms,is_deleted) VALUES "+values.String(), args...); err != nil {
			return 0, NewDbErr(core.ErrDbExecFail, err)
		}
	}
	// The versions are written and stay written. Returning before they are readable would let the caller derive
	// factors from the old actions, so a timeout is an error the caller retries; the retry writes nothing.
	if err := waitForQuestSidVersionVisible(ctx, q, table, sid, last); err != nil {
		return len(writes), NewDbErr(core.ErrDbReadFail, err)
	}
	return len(writes), nil
}

func (q *Queries) saveCorpActionsPg(ctx context.Context, sid int32, rows []corpActionRow) error {
	return q.inPgTx(ctx, func(tx *Queries) error {
		for _, row := range rows {
			if _, err := tx.db.Exec(ctx, `INSERT INTO `+corpActionTablePg+` (sid, ex_ms, type, ratio, cash, currency, pay_ms, is_deleted)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
ON CONFLICT (sid, ex_ms, type) DO UPDATE SET ratio = EXCLUDED.ratio, cash = EXCLUDED.cash,
  currency = EXCLUDED.currency, pay_ms = EXCLUDED.pay_ms, is_deleted = EXCLUDED.is_deleted`,
				sid, row.ExMS, row.Type, row.Ratio, row.Cash, row.Currency, row.PayMS, row.deleted); err != nil {
				return err
			}
		}
		return nil
	})
}

// inPgTx runs fn in a transaction of the query's connection (a savepoint when the handle is already inside a
// transaction). A handle that cannot begin one, such as a test double, runs fn directly.
func (q *Queries) inPgTx(ctx context.Context, fn func(tx *Queries) error) error {
	if _, ok := q.db.(dbBeginner); !ok {
		return fn(q)
	}
	tx, txq, err := q.begin(ctx)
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
func waitForQuestWalApplied(ctx context.Context, q *Queries, table, what string) error {
	ok, err := questWaitForCondition(ctx, questReadAfterWriteTimeout, questReadAfterWritePollInterval, func() (bool, error) {
		_, applied, suspended, err := queryCompactWalFallback(ctx, q.db, table)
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
	return waitForQuestTimestampVisible(ctx, q, "SELECT max(ts) FROM "+table+" WHERE sid = $1", []any{sid}, want,
		func() error {
			return errs.NewMsg(core.ErrDbReadFail, "questdb row version not visible before timeout: table=%s sid=%d", table, sid)
		})
}
