package catalog

import (
	"cmp"
	"context"
	"fmt"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg/errs"
)

// NameSourceUser is the source of names a user supplied. A reader prefers it to the names a venue reports.
const NameSourceUser = "user"

// InstrumentName is the display name of an instrument in one language from one source. Source is the venue id
// whose market table carried the name, or NameSourceUser. Lang is a banexg language tag (banexg.LangZh, ...).
// The names of a language are independent: nothing falls back from one language to another.
type InstrumentName struct {
	Sid       int32
	Lang      string
	Source    string
	Name      string
	UpdatedMs int64
}

type nameKey struct {
	sid  int32
	lang string
}

type nameRow struct {
	InstrumentName
	deleted bool
}

// NameSpec declares instrument_name (QuestDB instrument_name_q), keyed by (sid, lang, source). It is a side table
// of the instrument master: names change with other frequency and from other sources than the facts of an
// instrument, so they never create instrument versions. QuestDB keeps every version of a key (the newest wins);
// TimescaleDB holds one row per key.
var NameSpec = &storage.TableSpec{
	Quest: storage.NameTableQ, Pg: "instrument_name", PgIndexes: []string{"source"},
	Cols: []storage.ColSpec{
		{Name: "sid", Type: storage.ColInt32, Key: true},
		{Name: "lang", Type: storage.ColSymbol, Key: true, PgType: "varchar(16)"},
		{Name: "source", Type: storage.ColSymbol, Key: true, PgType: "varchar(64)"},
		{Name: "name", Type: storage.ColString},
		{Name: "updated_ms", Type: storage.ColInt64},
	},
}

// nameTable is the versioned table of instrument names. The scope of a write is the source: one venue sync is one
// write cycle and, on QuestDB, one visibility wait.
var nameTable = storage.NewVersionedTable(storage.VersionedSpec[nameKey, nameRow]{
	Table:  NameSpec,
	Scope:  "source",
	Select: []string{"sid", "lang", "source", "name", "updated_ms"},
	Key:    func(r *nameRow) nameKey { return nameKey{r.Sid, r.Lang} },
	Args:   func(r *nameRow) []any { return []any{r.Sid, r.Lang, r.Source, r.Name, r.UpdatedMs} },
	Scan: func(scan func(dest ...any) error, r *nameRow) error {
		var lang, source, name *string
		var updated *int64
		if err := scan(&r.Sid, &lang, &source, &name, &updated); err != nil {
			return err
		}
		r.Lang, r.Source, r.Name = orm.StrOrEmpty(lang), orm.StrOrEmpty(source), orm.StrOrEmpty(name)
		if updated != nil {
			r.UpdatedMs = *updated
		}
		return nil
	},
	Deleted:    func(r *nameRow) bool { return r.deleted },
	SetDeleted: func(r *nameRow, v bool) { r.deleted = v },
	Less: func(a, b *nameRow) int {
		return cmp.Or(cmp.Compare(a.Sid, b.Sid), strings.Compare(a.Lang, b.Lang))
	},
})

// NameSchemaStep is the schema step of instrument_name; the composition root passes it to EnsureSchema (see
// orm/schemas). It only creates the table if it is missing.
func NameSchemaStep() storage.RefSchemaStep {
	ensure := func(ctx context.Context, b storage.Backend, db storage.QuestExecer) error {
		for _, ddl := range b.DDL(NameSpec) {
			if _, err := db.Exec(ctx, ddl); err != nil {
				return err
			}
		}
		return nil
	}
	return storage.RefSchemaStep{Name: "instrument_name",
		Quest: func(ctx context.Context, db storage.QuestExecer) error {
			return ensure(ctx, &storage.QuestBackend{}, db)
		},
		Pg: func(ctx context.Context, db storage.PgSchemaDB) error { return ensure(ctx, &storage.PgBackend{}, db) }}
}

func validInstrumentName(n *InstrumentName) error {
	switch {
	case n.Sid <= 0:
		return fmt.Errorf("instrument name needs a sid")
	case strings.TrimSpace(n.Lang) == "" || len(n.Lang) > 16:
		return fmt.Errorf("instrument name of sid %d needs a language tag of 1 to 16 characters", n.Sid)
	case strings.TrimSpace(n.Source) == "" || len(n.Source) > 64:
		return fmt.Errorf("instrument name of sid %d needs a source of 1 to 64 characters", n.Sid)
	case strings.TrimSpace(n.Name) == "":
		return fmt.Errorf("instrument name of sid %d (%s) is empty", n.Sid, n.Lang)
	}
	return nil
}

// ListInstrumentNames returns the stored names of the instruments sids (nil = every instrument) from source
// ("" = every source), ordered by sid, language and source. A database without the table (one that was never
// opened by a version that creates it) has no names.
func (q Store) ListInstrumentNames(ctx context.Context, sids []int32, source string) ([]InstrumentName, *errs.Error) {
	var f storage.CurrentFilter
	if len(sids) > 0 {
		f.Keys = append(f.Keys, storage.InInts("sid", sids))
	}
	if source != "" {
		f.Keys = append(f.Keys, storage.Eq("source", source))
	}
	rows, err := nameTable.Current(ctx, q.Queries, f, " ORDER BY sid, lang, source")
	if err != nil {
		if storage.KindOf(err) == orm.ErrSchema {
			return nil, nil // a database that never ran the names schema step has no names
		}
		return nil, storage.NewDbErr(core.ErrDbReadFail, err)
	}
	out := make([]InstrumentName, 0, len(rows))
	for i := range rows {
		if !rows[i].deleted {
			out = append(out, rows[i].InstrumentName)
		}
	}
	return out, nil
}

// SaveInstrumentNames upserts the names of one source by (sid, lang, source). A name equal to the stored one is not
// rewritten, so repeating a sync writes nothing; of several items with one key the last wins. UpdatedMs of an
// item is stamped with nowMS when it is written. It returns the number of rows written.
//
// QuestDB: the write cycle plans from rows read after the table's earlier WAL transactions are applied, the new
// versions get reserved increasing timestamps, and the call returns only after the last one can be read back.
// A visibility timeout is a retryable core.ErrDbReadFail: the versions stay written and a retry writes nothing.
func (q Store) SaveInstrumentNames(ctx context.Context, source string, items []InstrumentName, nowMS int64) (int, *errs.Error) {
	want := make(map[nameKey]InstrumentName, len(items))
	for _, item := range items {
		item.Source = source
		item.Name = strings.TrimSpace(item.Name)
		if err := validInstrumentName(&item); err != nil {
			return 0, errs.New(core.ErrBadConfig, err)
		}
		want[nameKey{item.Sid, item.Lang}] = item
	}
	if len(want) == 0 {
		return 0, nil
	}
	return nameTable.Write(ctx, q.Queries, source, func(stored map[nameKey]nameRow) []nameRow {
		var writes []nameRow
		for key, item := range want {
			if old, ok := stored[key]; ok && !old.deleted && old.Name == item.Name {
				continue
			}
			item.UpdatedMs = nowMS
			writes = append(writes, nameRow{InstrumentName: item})
		}
		return writes
	})
}
