package adjust

import (
	"cmp"
	"context"
	"sort"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/lock"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg/errs"
)

// lockAdjustWriter serializes the writers of one instrument's adjustment data (corporate actions and factors)
// of this storage inside the process, so a writer never plans from rows another local writer has inserted but
// QuestDB has not applied.
func LockAdjustWriter(s *storage.Storage, table string, sid int32) func() {
	return storage.Attached[adjustWriters](s).Lock(adjustWriterKey{table: table, sid: sid})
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

type corpActionRow struct {
	orm.CorpAction
	deleted bool
}

// ListCorpActions returns the stored corporate actions of sid with startMS <= ExMS < endMS (endMS <= 0: no upper
// bound), ascending by ex time and type. Removed actions are not returned.
func (q Store) ListCorpActions(ctx context.Context, sid int32, startMS, endMS int64) ([]*orm.CorpAction, *errs.Error) {
	rows, err := q.ListCorpActionRows(ctx, sid, startMS, endMS)
	if err != nil {
		return nil, storage.NewDbErr(core.ErrDbReadFail, err)
	}
	out := make([]*orm.CorpAction, 0, len(rows))
	for i := range rows {
		if !rows[i].deleted {
			out = append(out, &rows[i].CorpAction)
		}
	}
	return out, nil
}

// corpActionTable is the versioned table of corporate actions, scoped by instrument.
var CorpActionTable = storage.NewVersionedTable(storage.VersionedSpec[orm.CorpActionKey, corpActionRow]{
	Table: &storage.TableSpec{
		Quest: storage.CorpActionTableQ, Pg: storage.CorpActionTablePg, PgSoftDelete: true,
		Cols: []storage.ColSpec{
			{Name: "sid", Type: storage.ColInt32, Key: true},
			{Name: "ex_ms", Type: storage.ColInt64, Key: true},
			{Name: "type", Type: storage.ColSymbol, Key: true, PgType: "varchar(16)"},
			{Name: "ratio", Type: storage.ColFloat64},
			{Name: "cash", Type: storage.ColFloat64},
			{Name: "currency", Type: storage.ColSymbol, PgType: "varchar(16)"},
			{Name: "pay_ms", Type: storage.ColInt64},
		},
	},
	Scope:  "sid",
	Select: []string{"sid", "ex_ms", "type", "ratio", "cash", "currency", "pay_ms"},
	Key:    func(r *corpActionRow) orm.CorpActionKey { return r.Key() },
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
		row.Type, row.Currency = orm.StrOrEmpty(typ), orm.StrOrEmpty(currency)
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
func (q Store) ListCorpActionRows(ctx context.Context, sid int32, startMS, endMS int64) ([]corpActionRow, error) {
	f := storage.CurrentFilter{Keys: []storage.CondFn{storage.Eq("sid", sid)}, Facts: []storage.CondFn{storage.Cmp("ex_ms", ">=", startMS)}, Tombstones: true}
	if endMS > 0 {
		f.Facts = append(f.Facts, storage.Cmp("ex_ms", "<", endMS))
	}
	return CorpActionTable.Current(ctx, q.Queries, f, " ORDER BY ex_ms, type")
}

// SaveCorpActions upserts corporate actions by (sid, ex time, type) and returns how many rows were written. It
// is idempotent: an action whose stored facts are unchanged is not rewritten, and a removed action that is saved
// again becomes live. Of several items with one key the last wins.
//
// QuestDB: per instrument the diff is planned only after earlier WAL transactions of the table are applied, the
// new versions get reserved, strictly increasing timestamps, and the call returns after the last version can be
// read back. A visibility timeout is a retryable core.ErrDbReadFail: the versions stay written, and a retry finds
// them and writes nothing.
func (q Store) SaveCorpActions(ctx context.Context, items []*orm.CorpAction) (int, *errs.Error) {
	bySid := make(map[int32]map[orm.CorpActionKey]*orm.CorpAction)
	for _, item := range items {
		if err := item.Validate(); err != nil {
			return 0, errs.New(core.ErrBadConfig, err)
		}
		group := bySid[item.Sid]
		if group == nil {
			group = make(map[orm.CorpActionKey]*orm.CorpAction)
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
		n, err := q.writeCorpActions(ctx, sid, func(stored map[orm.CorpActionKey]corpActionRow) []corpActionRow {
			var writes []corpActionRow
			for key, item := range bySid[sid] {
				if old, ok := stored[key]; ok && !old.deleted && old.SameFacts(item) {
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
func (q Store) DelCorpActions(ctx context.Context, sid int32, keys ...orm.CorpActionKey) (int, *errs.Error) {
	if len(keys) == 0 {
		return 0, nil
	}
	want := make(map[orm.CorpActionKey]bool, len(keys))
	for _, key := range keys {
		want[key] = true
	}
	return q.writeCorpActions(ctx, sid, func(stored map[orm.CorpActionKey]corpActionRow) []corpActionRow {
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
func (q Store) PurgeCorpActions(ctx context.Context, sid int32, startMS, endMS int64) (int, *errs.Error) {
	return q.writeCorpActions(ctx, sid, func(stored map[orm.CorpActionKey]corpActionRow) []corpActionRow {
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
func (q Store) writeCorpActions(ctx context.Context, sid int32, plan func(map[orm.CorpActionKey]corpActionRow) []corpActionRow) (int, *errs.Error) {
	return CorpActionTable.Write(ctx, q.Queries, sid, plan)
}
