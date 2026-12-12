package orm

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/banbox/banbot/orm/qdbx"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

// fakeScan assigns one row of column values to Scan destinations the way a driver does: a value goes into a
// plain or a nullable (pointer) destination, nil leaves the zero value, and a timestamp read into an integer
// destination is its UTC microseconds (`cast(ts as long)`).
func fakeScan(dest []any, vals []any) error {
	if len(dest) != len(vals) {
		return fmt.Errorf("fake scan: %d destinations for %d columns", len(dest), len(vals))
	}
	timeType := reflect.TypeOf(time.Time{})
	for i, v := range vals {
		out := reflect.ValueOf(dest[i]).Elem()
		if v == nil {
			out.SetZero()
			continue
		}
		base := out.Type()
		if base.Kind() == reflect.Pointer {
			base = base.Elem()
		}
		if ts, ok := v.(time.Time); ok && base != timeType {
			v = ts.UnixMicro()
		}
		val := reflect.ValueOf(v)
		if !val.Type().ConvertibleTo(base) {
			return fmt.Errorf("fake scan: column %d: cannot scan %T into %s", i, v, out.Type())
		}
		if out.Kind() == reflect.Pointer {
			ptr := reflect.New(base)
			ptr.Elem().Set(val.Convert(base))
			out.Set(ptr)
		} else {
			out.Set(val.Convert(base))
		}
	}
	return nil
}

// fakeRow is one result row (or an error) of a QueryRow double.
type fakeRow struct {
	vals []any
	err  error
}

func (r fakeRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	return fakeScan(dest, r.vals)
}

// fakeRows is a pgx.Rows double over rows of column values.
type fakeRows struct {
	rows [][]any
	idx  int
}

func newFakeRows(rows [][]any) *fakeRows { return &fakeRows{rows: rows, idx: -1} }

func (r *fakeRows) Close()                                       {}
func (r *fakeRows) Err() error                                   { return nil }
func (r *fakeRows) CommandTag() pgconn.CommandTag                { return pgconn.CommandTag{} }
func (r *fakeRows) FieldDescriptions() []pgconn.FieldDescription { return nil }
func (r *fakeRows) RawValues() [][]byte                          { return nil }
func (r *fakeRows) Conn() *pgx.Conn                              { return nil }
func (r *fakeRows) TypeMap() *pgtype.Map                         { return nil }
func (r *fakeRows) Values() ([]any, error)                       { return r.rows[r.idx], nil }
func (r *fakeRows) Next() bool                                   { r.idx++; return r.idx < len(r.rows) }
func (r *fakeRows) Scan(dest ...any) error                       { return fakeScan(dest, r.rows[r.idx]) }

// instrumentRowValues is the stored row of an instrument in instrumentColumns order, ts as UTC microseconds.
func instrumentRowValues(item *Instrument) []any {
	args, err := instrumentArgs(item, item.Ver)
	if err != nil {
		panic(err)
	}
	return args
}

// instrumentFakeRow is the row a SELECT of instrumentColumns returns for item.
func instrumentFakeRow(item *Instrument) fakeRow {
	return fakeRow{vals: instrumentRowValues(item)}
}

// instrumentFromArgs decodes the 36 insert arguments of one version (instrumentArgs) the way the database
// would return the row: through scanInstrument.
func instrumentFromArgs(args []any) *Instrument {
	item, err := scanInstrument(fakeRow{vals: args[:36]})
	if err != nil {
		panic(err)
	}
	return item
}

type memInsVersion struct {
	ins     *Instrument
	deleted bool
	wait    int // QuestDB: reads of the table left before the row is visible; < 0 = never
}

type memAliasVersion struct {
	alias   SymbolAlias
	ts      time.Time
	deleted bool
	wait    int
}

// memInstrumentDB is an in-memory instrument master for both backends: it understands exactly the statements
// of instrument_store.go, pub_meta_queries.go and pg_queries.go (compatibility path) and fails on any other.
//
// QuestDB mode models the WAL: a written row becomes visible to reads of its table after Lag more reads
// (0 = at once, < 0 = never), so the polling and the timeout paths can be driven.
type memInstrumentDB struct {
	mu    sync.Mutex
	quest bool
	Lag   int
	// visTweaks adjust the visibility windows of every catalog created on this master afterwards.
	visTweaks []func(*qdbx.Visibility)

	vers      []*memInsVersion // instrument_q, or instrument_ver
	cur       map[int32]*Instrument
	aliasVers []*memAliasVersion // symbol_alias_q
	aliases   map[string]SymbolAlias

	InsWrites   int // versions written (new instruments, updates, tombstones)
	AliasWrites int
	Statements  []string // every Exec and every writing QueryRow
}

func newMemInstrumentDB(quest bool) *memInstrumentDB {
	return &memInstrumentDB{quest: quest, cur: map[int32]*Instrument{}, aliases: map[string]SymbolAlias{}}
}

func memAliasKey(a SymbolAlias) string {
	return fmt.Sprintf("%s\x00%s\x00%d", a.Source, a.RawID, a.StartMs)
}

// pollIns ages pending instrument rows by one read. Call with mu held.
func (d *memInstrumentDB) pollIns() {
	for _, v := range d.vers {
		if v.wait > 0 {
			v.wait--
		}
	}
}

func (d *memInstrumentDB) pollAlias() {
	for _, v := range d.aliasVers {
		if v.wait > 0 {
			v.wait--
		}
	}
}

// latest returns the latest visible version per sid (QuestDB LATEST BY sid), tombstones included.
func (d *memInstrumentDB) latest() map[int32]*memInsVersion {
	out := make(map[int32]*memInsVersion)
	for _, v := range d.vers {
		if v.wait != 0 {
			continue
		}
		if cur := out[v.ins.ID]; cur == nil || v.ins.Ver >= cur.ins.Ver {
			out[v.ins.ID] = v
		}
	}
	return out
}

// live returns the current live instruments by sid.
func (d *memInstrumentDB) live() []*Instrument {
	var out []*Instrument
	if d.quest {
		for _, v := range d.latest() {
			if !v.deleted {
				out = append(out, v.ins)
			}
		}
	} else {
		for _, item := range d.cur {
			out = append(out, item)
		}
	}
	slices.SortFunc(out, func(a, b *Instrument) int { return cmp.Compare(a.ID, b.ID) })
	return out
}

// Versions returns every stored version of sid (tombstones included), visible or not, oldest first.
func (d *memInstrumentDB) Versions(sid int32) []*memInsVersion {
	d.mu.Lock()
	defer d.mu.Unlock()
	var out []*memInsVersion
	for _, v := range d.vers {
		if v.ins.ID == sid {
			out = append(out, v)
		}
	}
	return out
}

// seed stores instruments as already visible rows without counting them as writes.
func (d *memInstrumentDB) seed(items ...*Instrument) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, item := range items {
		cp := item.Clone()
		cp.normalize()
		if cp.Ver == 0 {
			cp.Ver = int64(1_600_000_000_000_000) + int64(len(d.vers))
		}
		d.vers = append(d.vers, &memInsVersion{ins: cp})
		if !d.quest {
			d.cur[cp.ID] = cp
		}
	}
}

func (d *memInstrumentDB) seedAliases(aliases ...SymbolAlias) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, a := range aliases {
		if d.quest {
			d.aliasVers = append(d.aliasVers, &memAliasVersion{alias: a, ts: time.UnixMicro(1_600_000_000_000_000 + int64(len(d.aliasVers)))})
		} else {
			d.aliases[memAliasKey(a)] = a
		}
	}
}

func (d *memInstrumentDB) liveAliases() []SymbolAlias {
	var out []SymbolAlias
	if d.quest {
		latest := make(map[string]*memAliasVersion)
		for _, v := range d.aliasVers {
			if v.wait != 0 {
				continue
			}
			key := memAliasKey(v.alias)
			if cur := latest[key]; cur == nil || !v.ts.Before(cur.ts) {
				latest[key] = v
			}
		}
		for _, v := range latest {
			if !v.deleted {
				out = append(out, v.alias)
			}
		}
	} else {
		for _, a := range d.aliases {
			out = append(out, a)
		}
	}
	slices.SortFunc(out, func(a, b SymbolAlias) int {
		return cmp.Or(cmp.Compare(a.Source, b.Source), cmp.Compare(a.RawID, b.RawID), cmp.Compare(a.StartMs, b.StartMs))
	})
	return out
}

func (d *memInstrumentDB) Exec(_ context.Context, sql string, args ...interface{}) (pgconn.CommandTag, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.Statements = append(d.Statements, sql)
	switch {
	case d.quest && strings.HasPrefix(sql, "INSERT INTO instrument_q ("):
		if len(args) != 37 {
			return pgconn.CommandTag{}, fmt.Errorf("instrument_q insert has %d arguments", len(args))
		}
		item := instrumentFromArgs(args)
		// DEDUP UPSERT KEYS(sid, ts): a row of the same key replaces the earlier one
		d.vers = slices.DeleteFunc(d.vers, func(v *memInsVersion) bool { return v.ins.ID == item.ID && v.ins.Ver == item.Ver })
		d.vers = append(d.vers, &memInsVersion{ins: item, deleted: args[36].(bool), wait: d.Lag})
		d.InsWrites++
	case d.quest && strings.HasPrefix(sql, "INSERT INTO symbol_alias_q ("):
		a := SymbolAlias{Source: args[1].(string), RawID: args[2].(string), StartMs: args[3].(int64), Sid: args[4].(int32), EndMs: args[5].(int64)}
		d.aliasVers = append(d.aliasVers, &memAliasVersion{alias: a, ts: args[0].(time.Time), deleted: args[6].(bool), wait: d.Lag})
		d.AliasWrites++
	case !d.quest && sql == pgUpdateInstrumentSQL:
		item := instrumentFromArgs(args)
		if d.cur[item.ID] == nil {
			return pgconn.NewCommandTag("UPDATE 0"), nil
		}
		d.vers = append(d.vers, &memInsVersion{ins: item})
		d.cur[item.ID] = item
		d.InsWrites++
	case !d.quest && strings.HasPrefix(sql, "WITH v AS (INSERT INTO instrument_ver (") && strings.Contains(sql, "DELETE FROM instrument WHERE sid"):
		item := instrumentFromArgs(args)
		d.vers = append(d.vers, &memInsVersion{ins: item, deleted: true})
		delete(d.cur, item.ID)
		d.InsWrites++
	case !d.quest && sql == pgInsertRuleVersionSQL:
		// a historical version: instrument_ver only (the current row is untouched), a version of the same time is replaced
		item := instrumentFromArgs(args)
		d.vers = slices.DeleteFunc(d.vers, func(v *memInsVersion) bool { return v.ins.ID == item.ID && v.ins.Ver == item.Ver })
		d.vers = append(d.vers, &memInsVersion{ins: item})
		d.InsWrites++
	case !d.quest && strings.HasPrefix(sql, "INSERT INTO symbol_alias ("):
		a := SymbolAlias{Source: args[0].(string), RawID: args[1].(string), StartMs: args[2].(int64), Sid: args[3].(int32), EndMs: args[4].(int64)}
		d.aliases[memAliasKey(a)] = a
		d.AliasWrites++
	case !d.quest && strings.HasPrefix(sql, "DELETE FROM symbol_alias WHERE"):
		delete(d.aliases, memAliasKey(SymbolAlias{Source: args[0].(string), RawID: args[1].(string), StartMs: args[2].(int64)}))
		d.AliasWrites++
	default:
		return pgconn.CommandTag{}, errors.New("memInstrumentDB: unexpected Exec: " + sql)
	}
	return pgconn.NewCommandTag("INSERT 0 1"), nil
}

func (d *memInstrumentDB) QueryRow(_ context.Context, sql string, args ...interface{}) pgx.Row {
	if row, ok := metadataTestQueryRow(sql); ok {
		return row
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	maxSID := func() fakeRow {
		var maxID int32
		for _, item := range d.live() {
			maxID = max(maxID, item.ID)
		}
		for _, v := range d.vers {
			if v.wait == 0 {
				maxID = max(maxID, v.ins.ID)
			}
		}
		if maxID == 0 {
			return fakeRow{vals: []any{nil}}
		}
		return fakeRow{vals: []any{maxID}}
	}
	switch {
	case d.quest && sql == "SELECT max(sid) FROM instrument_q":
		d.pollIns()
		return maxSID()
	case !d.quest && sql == "SELECT max(sid) FROM instrument":
		return maxSID()
	case d.quest && strings.Contains(sql, "LATEST BY sid WHERE sid = $1"):
		d.pollIns()
		if v := d.latest()[args[0].(int32)]; v != nil && !v.deleted {
			return instrumentFakeRow(v.ins)
		}
		return fakeRow{err: pgx.ErrNoRows}
	case d.quest && strings.Contains(sql, "WHERE scope = $1 AND symbol = $2"):
		d.pollIns()
		for _, item := range d.live() {
			if item.Scope == args[0].(string) && item.Symbol == args[1].(string) {
				return instrumentFakeRow(item)
			}
		}
		return fakeRow{err: pgx.ErrNoRows}
	case d.quest && sql == "SELECT max(ts) FROM instrument_q WHERE sid = $1":
		d.pollIns()
		var maxTS int64
		for _, v := range d.vers {
			if v.wait == 0 && v.ins.ID == args[0].(int32) {
				maxTS = max(maxTS, v.ins.Ver)
			}
		}
		if maxTS == 0 {
			return fakeRow{vals: []any{nil}}
		}
		return fakeRow{vals: []any{time.UnixMicro(maxTS).UTC()}}
	case d.quest && sql == "SELECT max(ts) FROM instrument_q WHERE sid = $1 AND ts = $2":
		d.pollIns()
		for _, v := range d.vers {
			if v.wait == 0 && v.ins.ID == args[0].(int32) && v.ins.Ver == args[1].(time.Time).UnixMicro() {
				return fakeRow{vals: []any{time.UnixMicro(v.ins.Ver).UTC()}}
			}
		}
		return fakeRow{vals: []any{nil}}
	case d.quest && sql == "SELECT max(ts) FROM symbol_alias_q":
		d.pollAlias()
		var maxTS time.Time
		for _, v := range d.aliasVers {
			if v.wait == 0 && v.ts.After(maxTS) {
				maxTS = v.ts
			}
		}
		if maxTS.IsZero() {
			return fakeRow{vals: []any{nil}}
		}
		return fakeRow{vals: []any{maxTS}}
	case !d.quest && strings.HasSuffix(sql, "FROM instrument WHERE sid = $1"):
		if item := d.cur[args[0].(int32)]; item != nil {
			return instrumentFakeRow(item)
		}
		return fakeRow{err: pgx.ErrNoRows}
	case !d.quest && strings.HasPrefix(sql, "INSERT INTO instrument ("):
		// compatibility insert of doubles: ON CONFLICT (scope, symbol) returns the stored row
		d.Statements = append(d.Statements, sql)
		item := instrumentFromArgs(args)
		for _, cur := range d.cur {
			if cur.Scope == item.Scope && cur.Symbol == item.Symbol {
				return instrumentFakeRow(cur)
			}
		}
		d.cur[item.ID] = item
		d.vers = append(d.vers, &memInsVersion{ins: item})
		d.InsWrites++
		return instrumentFakeRow(item)
	}
	return fakeRow{err: errors.New("memInstrumentDB: unexpected QueryRow: " + sql)}
}

func (d *memInstrumentDB) Query(_ context.Context, sql string, args ...interface{}) (pgx.Rows, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	switch {
	case strings.HasPrefix(sql, "SELECT DISTINCT scope"):
		if d.quest {
			d.pollIns()
		}
		var scopes []string
		for _, item := range d.live() {
			if !slices.Contains(scopes, item.Scope) {
				scopes = append(scopes, item.Scope)
			}
		}
		slices.Sort(scopes)
		rows := make([][]any, len(scopes))
		for i, scope := range scopes {
			rows[i] = []any{scope}
		}
		return newFakeRows(rows), nil
	case strings.Contains(sql, ", coalesce(is_deleted, false) FROM instrument"):
		if d.quest {
			d.pollIns()
		}
		var picked []*memInsVersion
		for _, v := range d.vers {
			if v.wait != 0 {
				continue
			}
			switch {
			case strings.Contains(sql, "WHERE sid = $1"):
				if v.ins.ID != args[0].(int32) {
					continue
				}
			case strings.Contains(sql, "WHERE scope = $1"):
				if v.ins.Scope != args[0].(string) {
					continue
				}
			}
			picked = append(picked, v)
		}
		slices.SortStableFunc(picked, func(a, b *memInsVersion) int {
			return cmp.Or(cmp.Compare(a.ins.ID, b.ins.ID), cmp.Compare(a.ins.Ver, b.ins.Ver))
		})
		rows := make([][]any, len(picked))
		for i, v := range picked {
			rows[i] = append(instrumentRowValues(v.ins), v.deleted)
		}
		return newFakeRows(rows), nil
	case strings.Contains(sql, "FROM symbol_alias") || strings.Contains(sql, "FROM (SELECT * FROM symbol_alias_q"):
		if d.quest {
			d.pollAlias()
		}
		var rows [][]any
		for _, a := range d.liveAliases() {
			if len(args) == 1 && a.Source != args[0].(string) {
				continue
			}
			rows = append(rows, []any{a.Sid, a.Source, a.RawID, a.StartMs, a.EndMs})
		}
		return newFakeRows(rows), nil
	case strings.Contains(sql, "FROM (SELECT * FROM instrument_q") || strings.Contains(sql, " FROM instrument"):
		if d.quest {
			d.pollIns()
		}
		var rows [][]any
		for _, item := range d.live() {
			if len(args) == 1 && item.Scope != args[0].(string) {
				continue
			}
			rows = append(rows, instrumentRowValues(item))
		}
		return newFakeRows(rows), nil
	}
	return nil, errors.New("memInstrumentDB: unexpected Query: " + sql)
}

func (d *memInstrumentDB) CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error) {
	return 0, errors.New("memInstrumentDB: unexpected CopyFrom")
}

// newMemCatalog builds a catalog bound to an in-memory instrument master of the given backend (the package
// backend switch follows it for the duration of the test) with its own storage identity and recovery directory.
func newMemCatalog(t *testing.T, quest bool, venue string) (*Catalog, *memInstrumentDB) {
	t.Helper()
	db := newMemInstrumentDB(quest)
	return newMemCatalogOn(t, db, venue), db
}

// newMemCatalogOn is another catalog (another runtime) on the same in-memory master.
func newMemCatalogOn(t *testing.T, db *memInstrumentDB, venue string) *Catalog {
	t.Helper()
	identity := fmt.Sprintf("test:%s:%p:%d", t.Name(), db, time.Now().UnixNano())
	storage := NewStorage(nil, db.quest, identity)
	storage.testDB = db
	for _, tweak := range db.visTweaks {
		tweak(storage.visibility())
	}
	allocator := NewSIDAllocatorForStorage(identity, "")
	t.Cleanup(func() {
		_ = os.RemoveAll(allocator.sharedReservationRoot())
		_ = os.RemoveAll(storage.ProcessLockRoot())
	})
	state := NewCatalogWithStorage(storage, allocator, venue)
	if err := BindExSymbolRecoveryDir(state, t.TempDir()); err != nil {
		t.Fatal(err)
	}
	return state
}

func fastWaitsTweak(timeout time.Duration) func(*qdbx.Visibility) {
	return func(vis *qdbx.Visibility) { vis.ReadTimeout, vis.ReadInterval = timeout, time.Millisecond }
}

func pollCountTweak(polls *int) func(*qdbx.Visibility) {
	return func(vis *qdbx.Visibility) {
		inner := vis.Poll
		if inner == nil {
			inner = qdbx.Poll
		}
		vis.Poll = func(ctx context.Context, w qdbx.Window, check func() (bool, error)) (bool, error) {
			return inner(ctx, w, func() (bool, error) {
				*polls++
				return check()
			})
		}
	}
}

// fastQuestWaits shortens the read-after-write wait of the QuestDB writes of the storage of c for a test.
func fastQuestWaits(c *Catalog, timeout time.Duration) {
	fastWaitsTweak(timeout)(c.Storage().visibility())
}

// fastQuestWaitsOn is fastQuestWaits for the catalogs created on db from now on.
func fastQuestWaitsOn(db *memInstrumentDB, timeout time.Duration) {
	db.visTweaks = append(db.visTweaks, fastWaitsTweak(timeout))
}

// countQuestPolls counts the checks of every visibility wait of the storage of c; the waits themselves run as in
// production (or as scripted before).
func countQuestPolls(c *Catalog, polls *int) { pollCountTweak(polls)(c.Storage().visibility()) }

// countQuestPollsOn is countQuestPolls for the catalogs created on db from now on.
func countQuestPollsOn(db *memInstrumentDB, polls *int) {
	db.visTweaks = append(db.visTweaks, pollCountTweak(polls))
}

// withScriptedPoll lets every QuestDB visibility wait check at most checks times and never sleep.
func withScriptedPoll(checks int) StorageOption {
	return withVisibilityPoll(func(_ context.Context, _ qdbx.Window, check func() (bool, error)) (bool, error) {
		for i := 0; i < checks; i++ {
			ok, err := check()
			if err != nil {
				return false, err
			}
			if ok {
				return true, nil
			}
		}
		return false, nil
	})
}
