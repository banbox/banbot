package catalog

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/qdbx"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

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

	vers      []*orm.MemInsVersion // instrument_q, or instrument_ver
	cur       map[int32]*orm.Instrument
	aliasVers []*orm.MemAliasVersion // symbol_alias_q
	aliases   map[string]orm.SymbolAlias

	InsWrites   int // versions written (new instruments, updates, tombstones)
	AliasWrites int
	Statements  []string // every Exec and every writing QueryRow
}

func NewMemInstrumentDB(quest bool) *memInstrumentDB {
	return &memInstrumentDB{quest: quest, cur: map[int32]*orm.Instrument{}, aliases: map[string]orm.SymbolAlias{}}
}

// pollIns ages pending instrument rows by one read. Call with mu held.
func (d *memInstrumentDB) pollIns() {
	for _, v := range d.vers {
		if v.Wait > 0 {
			v.Wait--
		}
	}
}

func (d *memInstrumentDB) pollAlias() {
	for _, v := range d.aliasVers {
		if v.Wait > 0 {
			v.Wait--
		}
	}
}

// latest returns the latest visible version per sid (QuestDB LATEST BY sid), tombstones included.
func (d *memInstrumentDB) latest() map[int32]*orm.MemInsVersion {
	out := make(map[int32]*orm.MemInsVersion)
	for _, v := range d.vers {
		if v.Wait != 0 {
			continue
		}
		if cur := out[v.Ins.ID]; cur == nil || v.Ins.Ver >= cur.Ins.Ver {
			out[v.Ins.ID] = v
		}
	}
	return out
}

// live returns the current live instruments by sid.
func (d *memInstrumentDB) live() []*orm.Instrument {
	var out []*orm.Instrument
	if d.quest {
		for _, v := range d.latest() {
			if !v.Deleted {
				out = append(out, v.Ins)
			}
		}
	} else {
		for _, item := range d.cur {
			out = append(out, item)
		}
	}
	slices.SortFunc(out, func(a, b *orm.Instrument) int { return cmp.Compare(a.ID, b.ID) })
	return out
}

// Versions returns every stored version of sid (tombstones included), visible or not, oldest first.
func (d *memInstrumentDB) Versions(sid int32) []*orm.MemInsVersion {
	d.mu.Lock()
	defer d.mu.Unlock()
	var out []*orm.MemInsVersion
	for _, v := range d.vers {
		if v.Ins.ID == sid {
			out = append(out, v)
		}
	}
	return out
}

// seed stores instruments as already visible rows without counting them as writes.
func (d *memInstrumentDB) seed(items ...*orm.Instrument) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, item := range items {
		cp := item.Clone()
		cp.Normalize()
		if cp.Ver == 0 {
			cp.Ver = int64(1_600_000_000_000_000) + int64(len(d.vers))
		}
		d.vers = append(d.vers, &orm.MemInsVersion{Ins: cp})
		if !d.quest {
			d.cur[cp.ID] = cp
		}
	}
}

func (d *memInstrumentDB) seedAliases(aliases ...orm.SymbolAlias) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, a := range aliases {
		if d.quest {
			d.aliasVers = append(d.aliasVers, &orm.MemAliasVersion{Alias: a, Ts: time.UnixMicro(1_600_000_000_000_000 + int64(len(d.aliasVers)))})
		} else {
			d.aliases[orm.MemAliasKey(a)] = a
		}
	}
}

func (d *memInstrumentDB) liveAliases() []orm.SymbolAlias {
	var out []orm.SymbolAlias
	if d.quest {
		latest := make(map[string]*orm.MemAliasVersion)
		for _, v := range d.aliasVers {
			if v.Wait != 0 {
				continue
			}
			key := orm.MemAliasKey(v.Alias)
			if cur := latest[key]; cur == nil || !v.Ts.Before(cur.Ts) {
				latest[key] = v
			}
		}
		for _, v := range latest {
			if !v.Deleted {
				out = append(out, v.Alias)
			}
		}
	} else {
		for _, a := range d.aliases {
			out = append(out, a)
		}
	}
	slices.SortFunc(out, func(a, b orm.SymbolAlias) int {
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
		item := orm.InstrumentFromArgs(args)
		// DEDUP UPSERT KEYS(sid, ts): a row of the same key replaces the earlier one
		d.vers = slices.DeleteFunc(d.vers, func(v *orm.MemInsVersion) bool { return v.Ins.ID == item.ID && v.Ins.Ver == item.Ver })
		d.vers = append(d.vers, &orm.MemInsVersion{Ins: item, Deleted: args[36].(bool), Wait: d.Lag})
		d.InsWrites++
	case d.quest && strings.HasPrefix(sql, "INSERT INTO symbol_alias_q ("):
		a := orm.SymbolAlias{Source: args[1].(string), RawID: args[2].(string), StartMs: args[3].(int64), Sid: args[4].(int32), EndMs: args[5].(int64)}
		d.aliasVers = append(d.aliasVers, &orm.MemAliasVersion{Alias: a, Ts: args[0].(time.Time), Deleted: args[6].(bool), Wait: d.Lag})
		d.AliasWrites++
	case !d.quest && sql == pgUpdateInstrumentSQL:
		item := orm.InstrumentFromArgs(args)
		if d.cur[item.ID] == nil {
			return pgconn.NewCommandTag("UPDATE 0"), nil
		}
		d.vers = append(d.vers, &orm.MemInsVersion{Ins: item})
		d.cur[item.ID] = item
		d.InsWrites++
	case !d.quest && strings.HasPrefix(sql, "WITH v AS (INSERT INTO instrument_ver (") && strings.Contains(sql, "DELETE FROM instrument WHERE sid"):
		item := orm.InstrumentFromArgs(args)
		d.vers = append(d.vers, &orm.MemInsVersion{Ins: item, Deleted: true})
		delete(d.cur, item.ID)
		d.InsWrites++
	case !d.quest && sql == pgInsertRuleVersionSQL:
		// a historical version: instrument_ver only (the current row is untouched), a version of the same time is replaced
		item := orm.InstrumentFromArgs(args)
		d.vers = slices.DeleteFunc(d.vers, func(v *orm.MemInsVersion) bool { return v.Ins.ID == item.ID && v.Ins.Ver == item.Ver })
		d.vers = append(d.vers, &orm.MemInsVersion{Ins: item})
		d.InsWrites++
	case !d.quest && strings.HasPrefix(sql, "INSERT INTO symbol_alias ("):
		a := orm.SymbolAlias{Source: args[0].(string), RawID: args[1].(string), StartMs: args[2].(int64), Sid: args[3].(int32), EndMs: args[4].(int64)}
		d.aliases[orm.MemAliasKey(a)] = a
		d.AliasWrites++
	case !d.quest && strings.HasPrefix(sql, "DELETE FROM symbol_alias WHERE"):
		delete(d.aliases, orm.MemAliasKey(orm.SymbolAlias{Source: args[0].(string), RawID: args[1].(string), StartMs: args[2].(int64)}))
		d.AliasWrites++
	default:
		return pgconn.CommandTag{}, errors.New("memInstrumentDB: unexpected Exec: " + sql)
	}
	return pgconn.NewCommandTag("INSERT 0 1"), nil
}

func (d *memInstrumentDB) QueryRow(_ context.Context, sql string, args ...interface{}) pgx.Row {
	if row, ok := orm.MetadataTestQueryRow(sql); ok {
		return row
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	maxSID := func() orm.FakeRow {
		var maxID int32
		for _, item := range d.live() {
			maxID = max(maxID, item.ID)
		}
		for _, v := range d.vers {
			if v.Wait == 0 {
				maxID = max(maxID, v.Ins.ID)
			}
		}
		if maxID == 0 {
			return orm.FakeRow{Vals: []any{nil}}
		}
		return orm.FakeRow{Vals: []any{maxID}}
	}
	switch {
	case d.quest && sql == "SELECT max(sid) FROM instrument_q":
		d.pollIns()
		return maxSID()
	case !d.quest && sql == "SELECT max(sid) FROM instrument":
		return maxSID()
	case d.quest && strings.Contains(sql, "LATEST BY sid WHERE sid = $1"):
		d.pollIns()
		if v := d.latest()[args[0].(int32)]; v != nil && !v.Deleted {
			return orm.InstrumentFakeRow(v.Ins)
		}
		return orm.FakeRow{Err: pgx.ErrNoRows}
	case d.quest && strings.Contains(sql, "WHERE scope = $1 AND symbol = $2"):
		d.pollIns()
		for _, item := range d.live() {
			if item.Scope == args[0].(string) && item.Symbol == args[1].(string) {
				return orm.InstrumentFakeRow(item)
			}
		}
		return orm.FakeRow{Err: pgx.ErrNoRows}
	case d.quest && sql == "SELECT max(ts) FROM instrument_q WHERE sid = $1":
		d.pollIns()
		var maxTS int64
		for _, v := range d.vers {
			if v.Wait == 0 && v.Ins.ID == args[0].(int32) {
				maxTS = max(maxTS, v.Ins.Ver)
			}
		}
		if maxTS == 0 {
			return orm.FakeRow{Vals: []any{nil}}
		}
		return orm.FakeRow{Vals: []any{time.UnixMicro(maxTS).UTC()}}
	case d.quest && sql == "SELECT max(ts) FROM instrument_q WHERE sid = $1 AND ts = $2":
		d.pollIns()
		for _, v := range d.vers {
			if v.Wait == 0 && v.Ins.ID == args[0].(int32) && v.Ins.Ver == args[1].(time.Time).UnixMicro() {
				return orm.FakeRow{Vals: []any{time.UnixMicro(v.Ins.Ver).UTC()}}
			}
		}
		return orm.FakeRow{Vals: []any{nil}}
	case d.quest && sql == "SELECT max(ts) FROM symbol_alias_q":
		d.pollAlias()
		var maxTS time.Time
		for _, v := range d.aliasVers {
			if v.Wait == 0 && v.Ts.After(maxTS) {
				maxTS = v.Ts
			}
		}
		if maxTS.IsZero() {
			return orm.FakeRow{Vals: []any{nil}}
		}
		return orm.FakeRow{Vals: []any{maxTS}}
	case !d.quest && strings.HasSuffix(sql, "FROM instrument WHERE sid = $1"):
		if item := d.cur[args[0].(int32)]; item != nil {
			return orm.InstrumentFakeRow(item)
		}
		return orm.FakeRow{Err: pgx.ErrNoRows}
	case !d.quest && strings.HasPrefix(sql, "INSERT INTO instrument ("):
		// compatibility insert of doubles: ON CONFLICT (scope, symbol) returns the stored row
		d.Statements = append(d.Statements, sql)
		item := orm.InstrumentFromArgs(args)
		for _, cur := range d.cur {
			if cur.Scope == item.Scope && cur.Symbol == item.Symbol {
				return orm.InstrumentFakeRow(cur)
			}
		}
		d.cur[item.ID] = item
		d.vers = append(d.vers, &orm.MemInsVersion{Ins: item})
		d.InsWrites++
		return orm.InstrumentFakeRow(item)
	}
	return orm.FakeRow{Err: errors.New("memInstrumentDB: unexpected QueryRow: " + sql)}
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
		return orm.NewFakeRows(rows), nil
	case strings.Contains(sql, ", coalesce(is_deleted, false) FROM instrument"):
		if d.quest {
			d.pollIns()
		}
		var picked []*orm.MemInsVersion
		for _, v := range d.vers {
			if v.Wait != 0 {
				continue
			}
			switch {
			case strings.Contains(sql, "WHERE sid = $1"):
				if v.Ins.ID != args[0].(int32) {
					continue
				}
			case strings.Contains(sql, "WHERE scope = $1"):
				if v.Ins.Scope != args[0].(string) {
					continue
				}
			}
			picked = append(picked, v)
		}
		slices.SortStableFunc(picked, func(a, b *orm.MemInsVersion) int {
			return cmp.Or(cmp.Compare(a.Ins.ID, b.Ins.ID), cmp.Compare(a.Ins.Ver, b.Ins.Ver))
		})
		rows := make([][]any, len(picked))
		for i, v := range picked {
			rows[i] = append(orm.InstrumentRowValues(v.Ins), v.Deleted)
		}
		return orm.NewFakeRows(rows), nil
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
		return orm.NewFakeRows(rows), nil
	case strings.Contains(sql, "FROM (SELECT * FROM instrument_q") || strings.Contains(sql, " FROM instrument"):
		if d.quest {
			d.pollIns()
		}
		var rows [][]any
		for _, item := range d.live() {
			if len(args) == 1 && item.Scope != args[0].(string) {
				continue
			}
			rows = append(rows, orm.InstrumentRowValues(item))
		}
		return orm.NewFakeRows(rows), nil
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
	db := NewMemInstrumentDB(quest)
	return newMemCatalogOn(t, db, venue), db
}

// newMemCatalogOn is another catalog (another runtime) on the same in-memory master.
func newMemCatalogOn(t *testing.T, db *memInstrumentDB, venue string) *Catalog {
	t.Helper()
	identity := fmt.Sprintf("test:%s:%p:%d", t.Name(), db, time.Now().UnixNano())
	storage := ormStorage.NewStorage(nil, db.quest, identity)
	storage.TestDB = db
	for _, tweak := range db.visTweaks {
		tweak(storage.Visibility())
	}
	allocator := NewSIDAllocatorForStorage(identity, "")
	t.Cleanup(func() {
		_ = os.RemoveAll(allocator.SharedReservationRoot())
		_ = os.RemoveAll(storage.ProcessLockRoot())
	})
	state := NewCatalogWithStorage(storage, allocator, venue)
	if err := BindExSymbolRecoveryDir(state, t.TempDir()); err != nil {
		t.Fatal(err)
	}
	return state
}
