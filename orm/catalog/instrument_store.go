package catalog

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/storage"
	"github.com/jackc/pgx/v5"
)

func (q Store) instrumentSelect() string { return q.catalogBackend().InstrumentSelect() }

func scanInstruments(rows pgx.Rows) ([]*orm.Instrument, error) {
	defer rows.Close()
	var out []*orm.Instrument
	for rows.Next() {
		item, err := orm.ScanInstrument(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, rows.Err()
}

// ListScopes returns the scopes that have at least one live instrument.
func (q Store) ListScopes(ctx context.Context) ([]string, error) {
	sqlText := q.catalogBackend().ListScopesSQL()
	rows, err := q.DB.Query(ctx, sqlText)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

// InstrumentFilter narrows an instrument read. Empty fields do not filter; a list matches any of its values.
type InstrumentFilter struct {
	Scopes []string
	Assets []string
	Kinds  []string
	// Symbols selects by exact symbol (for example the custom FX instrument "USD/CNY").
	Symbols []string
	// Sids is a keyed lookup: only these instruments are read.
	Sids []int32
}

// maxKeyedSids bounds the sid list of one statement; ListInstrumentsByIDs splits longer lists.
const maxKeyedSids = 1000

// sidList renders the sorted, de-duplicated sids as a comma list (numbers, written inline).
func (f InstrumentFilter) sidList() string {
	if len(f.Sids) == 0 {
		return ""
	}
	sids := slices.Clone(f.Sids)
	slices.Sort(sids)
	sids = slices.Compact(sids)
	var b strings.Builder
	for i, sid := range sids {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.Itoa(int(sid)))
	}
	return b.String()
}

// conds renders the filter as SQL conditions joined by AND, binding text values to args ($n). The sid list is
// included only when withSids (QuestDB puts it in the LATEST BY scan instead).
func (f InstrumentFilter) conds(args *[]any, withSids bool) string {
	var parts []string
	for _, c := range []struct {
		col  string
		vals []string
	}{{"scope", f.Scopes}, {"asset", f.Assets}, {"kind", f.Kinds}, {"symbol", f.Symbols}} {
		switch len(c.vals) {
		case 0:
		case 1:
			*args = append(*args, c.vals[0])
			parts = append(parts, fmt.Sprintf("%s = $%d", c.col, len(*args)))
		default:
			marks := make([]string, len(c.vals))
			for i, v := range c.vals {
				*args = append(*args, v)
				marks[i] = "$" + strconv.Itoa(len(*args))
			}
			parts = append(parts, c.col+" IN ("+strings.Join(marks, ",")+")")
		}
	}
	if sids := f.sidList(); withSids && sids != "" {
		parts = append(parts, "sid IN ("+sids+")")
	}
	return strings.Join(parts, " AND ")
}

// ListInstruments returns the current version of every live instrument of scope ("" = every scope), by sid.
func (q Store) ListInstruments(ctx context.Context, scope string) ([]*orm.Instrument, error) {
	f := InstrumentFilter{}
	if scope != "" {
		f.Scopes = []string{scope}
	}
	return q.QueryInstruments(ctx, f)
}

// QueryInstruments returns the current version of the live instruments that pass f, by sid. The database
// evaluates the filter, so the rows read are the rows returned (a sid list is a keyed lookup).
func (q Store) QueryInstruments(ctx context.Context, f InstrumentFilter) ([]*orm.Instrument, error) {
	sqlText, args := q.catalogBackend().ListInstrumentsSQL(f)
	rows, err := q.DB.Query(ctx, sqlText, args...)
	if err != nil {
		return nil, err
	}
	return scanInstruments(rows)
}

// ListInstrumentsByIDs returns the current versions of the given live sids, by sid. It is a keyed read: the
// cost follows the number of sids asked for, not the size of the instrument table.
func (q Store) ListInstrumentsByIDs(ctx context.Context, sids []int32) ([]*orm.Instrument, error) {
	if len(sids) == 0 {
		return nil, nil
	}
	sorted := slices.Clone(sids)
	slices.Sort(sorted)
	sorted = slices.Compact(sorted)
	var out []*orm.Instrument
	for len(sorted) > 0 {
		n := min(len(sorted), maxKeyedSids)
		items, err := q.QueryInstruments(ctx, InstrumentFilter{Sids: sorted[:n]})
		if err != nil {
			return nil, err
		}
		out = append(out, items...)
		sorted = sorted[n:]
	}
	return out, nil
}

// ScopeAssetCount is the number of live instruments of one asset class in one scope.
type ScopeAssetCount struct {
	Scope, Asset string
	Count        int
}

// ScopeAssetCounts counts the live instruments per (scope, asset), ordered by both; no instrument row is
// transferred.
func (q Store) ScopeAssetCounts(ctx context.Context) ([]ScopeAssetCount, error) {
	rows, err := q.DB.Query(ctx, q.catalogBackend().ScopeAssetCountsSQL())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ScopeAssetCount
	for rows.Next() {
		var c ScopeAssetCount
		var n int64
		if err := rows.Scan(&c.Scope, &c.Asset, &n); err != nil {
			return nil, err
		}
		c.Count = int(n)
		out = append(out, c)
	}
	return out, rows.Err()
}

type instrumentVersion struct {
	*orm.Instrument
	deleted bool
}

// listInstrumentVersions returns every stored version, tombstones included, ordered by (sid, ts).
// sid 0 = every instrument of scope ("" = all).
func (q Store) listInstrumentVersions(ctx context.Context, scope string, sid int32) ([]instrumentVersion, error) {
	sqlText := `SELECT ` + q.instrumentSelect() + `, coalesce(is_deleted, false) FROM ` + q.catalogBackend().InstrumentVersionTable()
	var args []any
	switch {
	case sid > 0:
		sqlText += ` WHERE sid = $1`
		args = []any{sid}
	case scope != "":
		sqlText += ` WHERE scope = $1`
		args = []any{scope}
	}
	sqlText += ` ORDER BY sid, ts`
	rows, err := q.DB.Query(ctx, sqlText, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []instrumentVersion
	for rows.Next() {
		var deleted bool
		item, err := orm.ScanInstrument(appendScan{rows, &deleted})
		if err != nil {
			return nil, err
		}
		out = append(out, instrumentVersion{item, deleted})
	}
	return out, rows.Err()
}

// appendScan scans one extra trailing column after the instrument columns.
type appendScan struct {
	row   orm.RowScanner
	extra any
}

func (a appendScan) Scan(dest ...any) error {
	return a.row.Scan(append(dest, a.extra)...)
}

// ListInstrumentVersions returns the stored versions of one instrument, oldest first (tombstones excluded).
func (q Store) ListInstrumentVersions(ctx context.Context, sid int32) ([]*orm.Instrument, error) {
	rows, err := q.listInstrumentVersions(ctx, "", sid)
	if err != nil {
		return nil, err
	}
	out := make([]*orm.Instrument, 0, len(rows))
	for _, row := range rows {
		if !row.deleted {
			out = append(out, row.Instrument)
		}
	}
	return out, nil
}

// ListInstrumentsAt returns, for every instrument of scope ("" = all), the version in effect at atMS: the last
// version written at or before it. An instrument whose first version is later is returned in that first version
// (the master only learns facts when it first sees the instrument; they are the best knowledge of earlier times).
// An instrument deleted at or before atMS is left out.
func (q Store) ListInstrumentsAt(ctx context.Context, scope string, atMS int64) ([]*orm.Instrument, error) {
	rows, err := q.listInstrumentVersions(ctx, scope, 0)
	if err != nil {
		return nil, err
	}
	return pickInstrumentVersions(rows, atMS), nil
}

// GetInstrumentAt is ListInstrumentsAt for one sid; nil when the instrument is unknown or deleted at atMS.
func (q Store) GetInstrumentAt(ctx context.Context, sid int32, atMS int64) (*orm.Instrument, error) {
	rows, err := q.listInstrumentVersions(ctx, "", sid)
	if err != nil {
		return nil, err
	}
	if picked := pickInstrumentVersions(rows, atMS); len(picked) > 0 {
		return picked[0], nil
	}
	return nil, nil
}

// pickInstrumentVersions selects per sid the version in effect at atMS from rows ordered by (sid, ts).
func pickInstrumentVersions(rows []instrumentVersion, atMS int64) []*orm.Instrument {
	sort.SliceStable(rows, func(i, j int) bool {
		if rows[i].ID != rows[j].ID {
			return rows[i].ID < rows[j].ID
		}
		return rows[i].Ver < rows[j].Ver
	})
	// versions are stamped in microseconds: everything written within the millisecond atMS is in effect at it
	atUS := atMS*1000 + 999
	var out []*orm.Instrument
	for i := 0; i < len(rows); {
		j, pick := i, -1
		for ; j < len(rows) && rows[j].ID == rows[i].ID; j++ {
			if rows[j].Ver <= atUS {
				pick = j
			}
		}
		if pick < 0 {
			for pick = i; pick < j && rows[pick].deleted; pick++ {
			}
		}
		if pick < j && !rows[pick].deleted {
			out = append(out, rows[pick].Instrument)
		}
		i = j
	}
	return out
}

func insertInstrumentQuest(ctx context.Context, db storage.DBTX, item *orm.Instrument, ts time.Time, deleted bool) error {
	args, err := orm.InstrumentArgs(item, ts)
	if err != nil {
		return err
	}
	_, err = db.Exec(ctx, `INSERT INTO instrument_q (`+orm.InstrumentColumns+`, is_deleted)
VALUES (`+orm.InstrumentParams+`, $37)`, append(args, deleted)...)
	return err
}

func questInstrumentBySID(ctx context.Context, q *storage.Queries, sid int32) (*orm.Instrument, error) {
	row := q.DB.QueryRow(ctx, `SELECT `+On(q).instrumentSelect()+`
FROM (SELECT * FROM instrument_q
  LATEST BY sid WHERE sid = $1)
WHERE sid = $1 AND coalesce(is_deleted, false) = false`, sid)
	return orm.ScanInstrument(row)
}

func questInstrumentsVisible(ctx context.Context, q *storage.Queries, expected []ExSymbolRecoveryRow) (bool, error) {
	if len(expected) == 0 {
		return true, nil
	}
	return q.WaitRead(ctx, func() (bool, error) {
		for _, row := range expected {
			item, err := questInstrumentBySID(ctx, q, row.ID)
			if err != nil {
				if storage.IsNotFound(err) {
					return false, nil
				}
				return false, err
			}
			if !row.matches(item) {
				return false, nil
			}
		}
		return true, nil
	})
}

func waitForQuestInstrumentVisible(ctx context.Context, q *storage.Queries, sid int32) (*orm.Instrument, error) {
	var item *orm.Instrument
	ok, err := q.WaitRead(ctx, func() (bool, error) {
		got, err := questInstrumentBySID(ctx, q, sid)
		if err != nil {
			if storage.IsNotFound(err) {
				return false, nil
			}
			return false, err
		}
		item = got
		return true, nil
	})
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, orm.NotVisibleError("questdb row not visible before timeout: table=instrument_q sid=%d", sid)
	}
	return item, nil
}

func waitForQuestInstrumentTimestampVisible(ctx context.Context, q *storage.Queries, sid int32, want time.Time) error {
	return storage.WaitForQuestTimestampVisible(ctx, q, `SELECT max(ts) FROM instrument_q WHERE sid = $1`, []any{sid}, want,
		func() error {
			return orm.NotVisibleError("questdb row version not visible before timeout: table=instrument_q sid=%d", sid)
		})
}

func (q Store) pgInstrumentBySID(ctx context.Context, sid int32) (*orm.Instrument, error) {
	item, err := orm.ScanInstrument(q.DB.QueryRow(ctx, `SELECT `+orm.InstrumentColumns+` FROM instrument WHERE sid = $1`, sid))
	if storage.IsNotFound(err) {
		return nil, nil
	}
	return item, err
}

// pgUpdateInstrumentSQL writes a new version and replaces the current row in one statement.
var pgUpdateInstrumentSQL = func() string {
	cols := strings.Split(strings.ReplaceAll(orm.InstrumentColumns, " ", ""), ",")
	params := strings.Split(strings.ReplaceAll(orm.InstrumentParams, " ", ""), ",")
	return `WITH v AS (INSERT INTO instrument_ver (` + orm.InstrumentColumns + `) VALUES (` + orm.InstrumentParams + `) RETURNING sid)
UPDATE instrument SET (` + strings.Join(cols[1:], ", ") + `) = (` + strings.Join(params[1:], ", ") + `)
WHERE sid = (SELECT sid FROM v)`
}()

// updateInstrument writes a new version of an existing instrument when mutate changes a persisted fact, and
// publishes it to the catalog. base is the caller's view of the instrument, used when the catalog has no entry.
// It reports whether a version was written.
//
// QuestDB: the current stored version is read with a visibility wait (the instrument may have just been added),
// the new version gets a reserved, strictly increasing timestamp, and the call returns only after that version
// is visible; a timeout is an error and the written version stays.
func (q Store) updateInstrument(ctx context.Context, state *Catalog, sid int32, base *orm.Instrument, mutate func(*orm.Instrument)) (bool, error) {
	if state == nil {
		return false, fmt.Errorf("instrument catalog is required")
	}
	be := q.catalogBackend()
	cur, err := be.CurrentInstrument(ctx, q.Queries, sid)
	if err != nil || cur == nil {
		return false, fmt.Errorf("update instrument: sid %d not found: %w", sid, err)
	}
	next := cur.Clone()
	mutate(next)
	next.ID = cur.ID
	next.Normalize()
	if next.Scope != cur.Scope || next.Symbol != cur.Symbol {
		if other := state.Get(next.Scope, next.Symbol); other != nil && other.ID != cur.ID {
			return false, fmt.Errorf("update instrument sid %d: %s already belongs to sid %d", sid, next.Key(), other.ID)
		}
	}
	if next.SameFacts(cur) {
		if state.BySID(sid) == nil {
			_ = state.publish(cur, base)
		}
		return false, nil
	}
	return be.WriteInstrumentVersion(ctx, q.Queries, state, cur, next, func() error { return state.publish(next, base) })
}

// SaveInstrument persists the facts of item as a new version of the instrument with the same ID. Nothing is
// written when no persisted fact differs from the stored current version.
func (q *CatalogQueries) SaveInstrument(ctx context.Context, item *orm.Instrument) (bool, error) {
	if q == nil || item == nil || item.ID <= 0 {
		return false, fmt.Errorf("save instrument: an instrument with an id is required")
	}
	state := q.SymbolState()
	if state == nil {
		return false, fmt.Errorf("explicit storage requires an explicit instrument catalog")
	}
	return On(q.Queries).updateInstrument(ctx, state, item.ID, item, func(next *orm.Instrument) {
		ver := next.Ver
		*next = *item.Clone()
		next.Ver = ver
	})
}

// SaveInstruments persists a batch of new versions of instruments the catalog already holds (same ID) and
// publishes them to it. An item whose facts equal the catalog's current version is skipped. It returns the number
// of versions written.
//
// QuestDB: the batch gets one run of reserved, strictly increasing timestamps above every current version and
// the call returns only after each written version is visible. A timeout is an error: the written versions stay
// in the table and in the catalog, and nothing is undone because of the missed read.
func (q *CatalogQueries) SaveInstruments(ctx context.Context, items []*orm.Instrument) (int, error) {
	if q == nil {
		return 0, fmt.Errorf("save instruments: a catalog query is required")
	}
	state := q.SymbolState()
	if state == nil {
		return 0, fmt.Errorf("explicit storage requires an explicit instrument catalog")
	}
	todo := make([]*orm.Instrument, 0, len(items))
	var floor int64
	for _, item := range items {
		if item == nil || item.ID <= 0 {
			return 0, fmt.Errorf("save instruments: an instrument with an id is required")
		}
		cur := state.BySID(item.ID)
		if cur == nil {
			return 0, fmt.Errorf("save instruments: sid %d is not in the catalog", item.ID)
		}
		next := item.Clone()
		next.Normalize()
		if next.SameFacts(cur) {
			continue
		}
		if next.Key() != cur.Key() {
			if other := state.Get(next.Scope, next.Symbol); other != nil && other.ID != cur.ID {
				return 0, fmt.Errorf("save instrument sid %d: %s already belongs to sid %d", cur.ID, next.Key(), other.ID)
			}
		}
		next.Ver = cur.Ver
		floor = max(floor, cur.Ver)
		todo = append(todo, next)
	}
	if len(todo) == 0 {
		return 0, nil
	}
	return On(q.Queries).catalogBackend().WriteInstrumentVersions(ctx, q.Queries, state, todo, floor, func(next *orm.Instrument) error { return state.publish(next, nil) })
}

// DelInstrument removes an instrument from the live master: a tombstone version on QuestDB, the current row on
// TimescaleDB (its history stays in instrument_ver, closed by a tombstone). The sid is never reused.
func (q *CatalogQueries) DelInstrument(ctx context.Context, sid int32) error {
	state := q.SymbolState()
	if state == nil {
		return fmt.Errorf("explicit storage requires an explicit instrument catalog")
	}
	return On(q.Queries).catalogBackend().DeleteInstrument(ctx, q.Queries, state, sid)
}

// aliasSpec declares symbol_alias, the ids other sources use for an instrument, keyed by (source, raw_id,
// start_ms). Its PG index on sid is created by the migration script.
var AliasSpec = &storage.TableSpec{
	Quest: storage.AliasTableQ, Pg: "symbol_alias", PgPKName: "symbol_alias_pkey", PgOpenOnNewLine: true,
	Cols: []storage.ColSpec{
		{Name: "source", Type: storage.ColSymbol, Key: true, PgType: "varchar(64)"},
		{Name: "raw_id", Type: storage.ColString, Key: true, PgType: "varchar(128)"},
		{Name: "start_ms", Type: storage.ColInt64, Key: true, PgDefault: "0"},
		{Name: "sid", Type: storage.ColInt32, NoDefault: true},
		{Name: "end_ms", Type: storage.ColInt64},
	},
}

// ListAliases returns the live aliases of source ("" = every source).
func (q Store) ListAliases(ctx context.Context, source string) ([]*orm.SymbolAlias, error) {
	return q.listAliases(ctx, source, nil)
}

// ListAliasesBySids returns the live aliases of the given instruments, ordered like ListAliases. sid is not part
// of the alias key (an alias can move to another instrument), so it filters the current rows: TimescaleDB uses
// the index on sid, QuestDB reads the alias table, which is small beside the instrument master.
func (q Store) ListAliasesBySids(ctx context.Context, sids []int32) ([]*orm.SymbolAlias, error) {
	if len(sids) == 0 {
		return nil, nil
	}
	return q.listAliases(ctx, "", sids)
}

func (q Store) listAliases(ctx context.Context, source string, sids []int32) ([]*orm.SymbolAlias, error) {
	var f storage.CurrentFilter
	if source != "" {
		f.Keys = append(f.Keys, storage.Eq("source", source))
	}
	if len(sids) > 0 {
		f.Facts = append(f.Facts, storage.InInts("sid", sids))
	}
	b := q.Backend()
	unlock, err := b.ReadLock(ctx, b.Table(AliasSpec))
	if err != nil {
		return nil, err
	}
	defer unlock()
	sqlText, args := b.SelectCurrent(AliasSpec, []string{"sid", "source", "raw_id", "start_ms", "end_ms"}, f,
		" ORDER BY source, raw_id, start_ms")
	rows, err := q.DB.Query(ctx, sqlText, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*orm.SymbolAlias
	for rows.Next() {
		var a orm.SymbolAlias
		var endMs *int64
		if err := rows.Scan(&a.Sid, &a.Source, &a.RawID, &a.StartMs, &endMs); err != nil {
			return nil, err
		}
		if endMs != nil {
			a.EndMs = *endMs
		}
		out = append(out, &a)
	}
	return out, rows.Err()
}

// SaveAliases upserts aliases by (source, raw_id, start_ms) and publishes them to the catalog. Aliases the
// catalog already holds unchanged are not written. On QuestDB the call returns after the last written version
// is visible; a timeout is an error and the rows stay.
func (q *CatalogQueries) SaveAliases(ctx context.Context, aliases []*orm.SymbolAlias) error {
	return q.writeAliases(ctx, aliases, false)
}

// DelAliases removes aliases (a tombstone on QuestDB).
func (q *CatalogQueries) DelAliases(ctx context.Context, aliases []*orm.SymbolAlias) error {
	return q.writeAliases(ctx, aliases, true)
}

func (q *CatalogQueries) writeAliases(ctx context.Context, aliases []*orm.SymbolAlias, del bool) error {
	state := q.SymbolState()
	if state == nil {
		return fmt.Errorf("explicit storage requires an explicit instrument catalog")
	}
	todo := make([]*orm.SymbolAlias, 0, len(aliases))
	for _, a := range aliases {
		if a == nil || a.Sid <= 0 || a.Source == "" || a.RawID == "" {
			return fmt.Errorf("symbol alias needs sid, source and raw_id")
		}
		if a.EndMs != 0 && a.EndMs <= a.StartMs {
			return fmt.Errorf("symbol alias %s/%s: end_ms %d is not after start_ms %d", a.Source, a.RawID, a.EndMs, a.StartMs)
		}
		if state.hasAlias(a) != del {
			continue
		}
		todo = append(todo, a)
	}
	if len(todo) == 0 {
		return nil
	}
	return On(q.Queries).catalogBackend().WriteAliases(ctx, q.Queries, state, todo, del)
}
