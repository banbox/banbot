package orm

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/lock"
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
)

// lockAdjustWriter serializes the writers of one instrument's adjustment data (corporate actions and factors)
// of this storage inside the process, so a writer never plans from rows another local writer has inserted but
// QuestDB has not applied.
func lockAdjustWriter(s *Storage, table string, sid int32) func() {
	return Attached[adjustWriters](s).Lock(adjustWriterKey{table: table, sid: sid})
}

// adjustWriterKey identifies the writers of one instrument's adjustment data in one table.
type adjustWriterKey struct {
	table string
	sid   int32
}

// adjustWriters is the lock table of lockAdjustWriter.
type adjustWriters struct {
	lock.KeyedMutex[adjustWriterKey]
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

// corpActionTable is the versioned table of corporate actions, scoped by instrument.
var corpActionTable = NewVersionedTable(VersionedSpec[CorpActionKey, corpActionRow]{
	Table: &TableSpec{
		Quest: corpActionTableQ, Pg: corpActionTablePg, PgSoftDelete: true,
		Cols: []ColSpec{
			{Name: "sid", Type: ColInt32, Key: true},
			{Name: "ex_ms", Type: ColInt64, Key: true},
			{Name: "type", Type: ColSymbol, Key: true, PgType: "varchar(16)"},
			{Name: "ratio", Type: ColFloat64},
			{Name: "cash", Type: ColFloat64},
			{Name: "currency", Type: ColSymbol, PgType: "varchar(16)"},
			{Name: "pay_ms", Type: ColInt64},
		},
	},
	Scope:  "sid",
	Select: []string{"sid", "ex_ms", "type", "ratio", "cash", "currency", "pay_ms"},
	Key:    func(r *corpActionRow) CorpActionKey { return r.Key() },
	Args: func(r *corpActionRow) []any {
		return []any{r.Sid, r.ExMS, r.Type, r.Ratio, r.Cash, r.Currency, r.PayMS}
	},
	Scan: func(scan func(dest ...any) error, row *corpActionRow) error {
		var typ, currency *string
		var ratio, cash *float64
		var payMS *int64
		if err := scan(&row.Sid, &row.ExMS, &typ, &ratio, &cash, &currency, &payMS); err != nil {
			return err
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
		return nil
	},
	Deleted:    func(r *corpActionRow) bool { return r.deleted },
	SetDeleted: func(r *corpActionRow, v bool) { r.deleted = v },
	Less: func(a, b *corpActionRow) int {
		if a.ExMS != b.ExMS {
			return cmp.Compare(a.ExMS, b.ExMS)
		}
		return strings.Compare(a.Type, b.Type)
	},
})

// listCorpActionRows reads the current row of every key of sid in the range, tombstones included.
func (q *Queries) listCorpActionRows(ctx context.Context, sid int32, startMS, endMS int64) ([]corpActionRow, error) {
	f := CurrentFilter{Keys: []CondFn{Eq("sid", sid)}, Facts: []CondFn{Cmp("ex_ms", ">=", startMS)}, Tombstones: true}
	if endMS > 0 {
		f.Facts = append(f.Facts, Cmp("ex_ms", "<", endMS))
	}
	return corpActionTable.Current(ctx, q, f, " ORDER BY ex_ms, type")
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
	return corpActionTable.Write(ctx, q, sid, plan)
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
	ok, err := q.waitRead(ctx, func() (bool, error) {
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
