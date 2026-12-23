package ormtest

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/qdbx"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// MemInstrumentDB is an in-memory instrument master for both backends: it understands exactly the statements
// of instrument_store.go, pub_meta_queries.go and pg_queries.go (compatibility path) and fails on any other.
//
// QuestDB mode models the WAL: a written row becomes visible to reads of its table after Lag more reads
// (0 = at once, < 0 = never), so the polling and the timeout paths can be driven.
type MemInstrumentDB struct {
	Mu    sync.Mutex
	Quest bool
	Lag   int
	// visTweaks adjust the visibility windows of every catalog created on this master afterwards.
	VisTweaks []func(*qdbx.Visibility)

	Vers      []*MemInsVersion // instrument_q, or instrument_ver
	Cur       map[int32]*orm.Instrument
	AliasVers []*MemAliasVersion // symbol_alias_q
	Aliases   map[string]orm.SymbolAlias

	// SeriesSids are the sids that have recorded series coverage (sranges rows).
	SeriesSids  map[int32]bool
	InsWrites   int // versions written (new instruments, updates, tombstones)
	AliasWrites int
	Statements  []string // every Exec and every writing QueryRow
	// RowsRead counts the instrument rows the master returned to reads of the live set: a keyed read returns only
	// the rows it was asked for, whatever the table holds.
	RowsRead int
}

func NewMemInstrumentDB(quest bool) *MemInstrumentDB {
	return &MemInstrumentDB{Quest: quest, Cur: map[int32]*orm.Instrument{}, Aliases: map[string]orm.SymbolAlias{}}
}

// pollIns ages pending instrument rows by one read. Call with mu held.
func (d *MemInstrumentDB) pollIns() {
	for _, v := range d.Vers {
		if v.Wait > 0 {
			v.Wait--
		}
	}
}

func (d *MemInstrumentDB) pollAlias() {
	for _, v := range d.AliasVers {
		if v.Wait > 0 {
			v.Wait--
		}
	}
}

// latest returns the latest visible version per sid (QuestDB LATEST BY sid), tombstones included.
func (d *MemInstrumentDB) Latest() map[int32]*MemInsVersion {
	out := make(map[int32]*MemInsVersion)
	for _, v := range d.Vers {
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
func (d *MemInstrumentDB) Live() []*orm.Instrument {
	var out []*orm.Instrument
	if d.Quest {
		for _, v := range d.Latest() {
			if !v.Deleted {
				out = append(out, v.Ins)
			}
		}
	} else {
		for _, item := range d.Cur {
			out = append(out, item)
		}
	}
	slices.SortFunc(out, func(a, b *orm.Instrument) int { return cmp.Compare(a.ID, b.ID) })
	return out
}

// Versions returns every stored version of sid (tombstones included), visible or not, oldest first.
func (d *MemInstrumentDB) Versions(sid int32) []*MemInsVersion {
	d.Mu.Lock()
	defer d.Mu.Unlock()
	var out []*MemInsVersion
	for _, v := range d.Vers {
		if v.Ins.ID == sid {
			out = append(out, v)
		}
	}
	return out
}

// seed stores instruments as already visible rows without counting them as writes.
func (d *MemInstrumentDB) Seed(items ...*orm.Instrument) {
	d.Mu.Lock()
	defer d.Mu.Unlock()
	for _, item := range items {
		cp := item.Clone()
		cp.Normalize()
		if cp.Ver == 0 {
			cp.Ver = int64(1_600_000_000_000_000) + int64(len(d.Vers))
		}
		d.Vers = append(d.Vers, &MemInsVersion{Ins: cp})
		if !d.Quest {
			d.Cur[cp.ID] = cp
		}
	}
}

func (d *MemInstrumentDB) SeedAliases(aliases ...orm.SymbolAlias) {
	d.Mu.Lock()
	defer d.Mu.Unlock()
	for _, a := range aliases {
		if d.Quest {
			d.AliasVers = append(d.AliasVers, &MemAliasVersion{Alias: a, Ts: time.UnixMicro(1_600_000_000_000_000 + int64(len(d.AliasVers)))})
		} else {
			d.Aliases[MemAliasKey(a)] = a
		}
	}
}

func (d *MemInstrumentDB) LiveAliases() []orm.SymbolAlias {
	var out []orm.SymbolAlias
	if d.Quest {
		latest := make(map[string]*MemAliasVersion)
		for _, v := range d.AliasVers {
			if v.Wait != 0 {
				continue
			}
			key := MemAliasKey(v.Alias)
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
		for _, a := range d.Aliases {
			out = append(out, a)
		}
	}
	slices.SortFunc(out, func(a, b orm.SymbolAlias) int {
		return cmp.Or(cmp.Compare(a.Source, b.Source), cmp.Compare(a.RawID, b.RawID), cmp.Compare(a.StartMs, b.StartMs))
	})
	return out
}

func (d *MemInstrumentDB) Exec(_ context.Context, sql string, args ...interface{}) (pgconn.CommandTag, error) {
	d.Mu.Lock()
	defer d.Mu.Unlock()
	d.Statements = append(d.Statements, sql)
	switch {
	case d.Quest && strings.HasPrefix(sql, "INSERT INTO instrument_q ("):
		if len(args) != 37 {
			return pgconn.CommandTag{}, fmt.Errorf("instrument_q insert has %d arguments", len(args))
		}
		item := InstrumentFromArgs(args)
		// DEDUP UPSERT KEYS(sid, ts): a row of the same key replaces the earlier one
		d.Vers = slices.DeleteFunc(d.Vers, func(v *MemInsVersion) bool { return v.Ins.ID == item.ID && v.Ins.Ver == item.Ver })
		d.Vers = append(d.Vers, &MemInsVersion{Ins: item, Deleted: args[36].(bool), Wait: d.Lag})
		d.InsWrites++
	case d.Quest && strings.HasPrefix(sql, "INSERT INTO symbol_alias_q ("):
		a := orm.SymbolAlias{Source: args[1].(string), RawID: args[2].(string), StartMs: args[3].(int64), Sid: args[4].(int32), EndMs: args[5].(int64)}
		d.AliasVers = append(d.AliasVers, &MemAliasVersion{Alias: a, Ts: args[0].(time.Time), Deleted: args[6].(bool), Wait: d.Lag})
		d.AliasWrites++
	case !d.Quest && strings.HasPrefix(sql, "WITH v AS (INSERT INTO instrument_ver (") && strings.Contains(sql, "UPDATE instrument SET"):
		item := InstrumentFromArgs(args)
		if d.Cur[item.ID] == nil {
			return pgconn.NewCommandTag("UPDATE 0"), nil
		}
		d.Vers = append(d.Vers, &MemInsVersion{Ins: item})
		d.Cur[item.ID] = item
		d.InsWrites++
	case !d.Quest && strings.HasPrefix(sql, "WITH v AS (INSERT INTO instrument_ver (") && strings.Contains(sql, "DELETE FROM instrument WHERE sid"):
		item := InstrumentFromArgs(args)
		d.Vers = append(d.Vers, &MemInsVersion{Ins: item, Deleted: true})
		delete(d.Cur, item.ID)
		d.InsWrites++
	case !d.Quest && strings.HasPrefix(sql, "INSERT INTO instrument_ver (") && strings.Contains(sql, "ON CONFLICT (sid, ts) DO UPDATE SET"):
		// a historical version: instrument_ver only (the current row is untouched), a version of the same time is replaced
		item := InstrumentFromArgs(args)
		d.Vers = slices.DeleteFunc(d.Vers, func(v *MemInsVersion) bool { return v.Ins.ID == item.ID && v.Ins.Ver == item.Ver })
		d.Vers = append(d.Vers, &MemInsVersion{Ins: item})
		d.InsWrites++
	case !d.Quest && strings.HasPrefix(sql, "INSERT INTO symbol_alias ("):
		a := orm.SymbolAlias{Source: args[0].(string), RawID: args[1].(string), StartMs: args[2].(int64), Sid: args[3].(int32), EndMs: args[4].(int64)}
		d.Aliases[MemAliasKey(a)] = a
		d.AliasWrites++
	case !d.Quest && strings.HasPrefix(sql, "DELETE FROM symbol_alias WHERE"):
		delete(d.Aliases, MemAliasKey(orm.SymbolAlias{Source: args[0].(string), RawID: args[1].(string), StartMs: args[2].(int64)}))
		d.AliasWrites++
	default:
		return pgconn.CommandTag{}, errors.New("MemInstrumentDB: unexpected Exec: " + sql)
	}
	return pgconn.NewCommandTag("INSERT 0 1"), nil
}

func (d *MemInstrumentDB) QueryRow(_ context.Context, sql string, args ...interface{}) pgx.Row {
	if row, ok := MetadataTestQueryRow(sql); ok {
		return row
	}
	d.Mu.Lock()
	defer d.Mu.Unlock()
	maxSID := func() FakeRow {
		var maxID int32
		for _, item := range d.Live() {
			maxID = max(maxID, item.ID)
		}
		for _, v := range d.Vers {
			if v.Wait == 0 {
				maxID = max(maxID, v.Ins.ID)
			}
		}
		if maxID == 0 {
			return FakeRow{Vals: []any{nil}}
		}
		return FakeRow{Vals: []any{maxID}}
	}
	switch {
	case strings.Contains(sql, "FROM sranges"):
		if d.SeriesSids[args[0].(int32)] {
			return FakeRow{Vals: []any{int64(1)}}
		}
		return FakeRow{Vals: []any{int64(0)}}
	case d.Quest && sql == "SELECT max(sid) FROM instrument_q":
		d.pollIns()
		return maxSID()
	case !d.Quest && sql == "SELECT max(sid) FROM instrument":
		return maxSID()
	case d.Quest && strings.Contains(sql, "LATEST BY sid WHERE sid = $1"):
		d.pollIns()
		if v := d.Latest()[args[0].(int32)]; v != nil && !v.Deleted {
			return InstrumentFakeRow(v.Ins)
		}
		return FakeRow{Err: pgx.ErrNoRows}
	case d.Quest && strings.Contains(sql, "WHERE scope = $1 AND symbol = $2"):
		d.pollIns()
		for _, item := range d.Live() {
			if item.Scope == args[0].(string) && item.Symbol == args[1].(string) {
				return InstrumentFakeRow(item)
			}
		}
		return FakeRow{Err: pgx.ErrNoRows}
	case d.Quest && sql == "SELECT max(ts) FROM instrument_q WHERE sid = $1":
		d.pollIns()
		var maxTS int64
		for _, v := range d.Vers {
			if v.Wait == 0 && v.Ins.ID == args[0].(int32) {
				maxTS = max(maxTS, v.Ins.Ver)
			}
		}
		if maxTS == 0 {
			return FakeRow{Vals: []any{nil}}
		}
		return FakeRow{Vals: []any{time.UnixMicro(maxTS).UTC()}}
	case d.Quest && sql == "SELECT max(ts) FROM instrument_q WHERE sid = $1 AND ts = $2":
		d.pollIns()
		for _, v := range d.Vers {
			if v.Wait == 0 && v.Ins.ID == args[0].(int32) && v.Ins.Ver == args[1].(time.Time).UnixMicro() {
				return FakeRow{Vals: []any{time.UnixMicro(v.Ins.Ver).UTC()}}
			}
		}
		return FakeRow{Vals: []any{nil}}
	case d.Quest && sql == "SELECT max(ts) FROM symbol_alias_q":
		d.pollAlias()
		var maxTS time.Time
		for _, v := range d.AliasVers {
			if v.Wait == 0 && v.Ts.After(maxTS) {
				maxTS = v.Ts
			}
		}
		if maxTS.IsZero() {
			return FakeRow{Vals: []any{nil}}
		}
		return FakeRow{Vals: []any{maxTS}}
	case !d.Quest && strings.HasSuffix(sql, "FROM instrument WHERE sid = $1"):
		if item := d.Cur[args[0].(int32)]; item != nil {
			return InstrumentFakeRow(item)
		}
		return FakeRow{Err: pgx.ErrNoRows}
	case !d.Quest && strings.HasPrefix(sql, "INSERT INTO instrument ("):
		// compatibility insert of doubles: ON CONFLICT (scope, symbol) returns the stored row
		d.Statements = append(d.Statements, sql)
		item := InstrumentFromArgs(args)
		for _, cur := range d.Cur {
			if cur.Scope == item.Scope && cur.Symbol == item.Symbol {
				return InstrumentFakeRow(cur)
			}
		}
		d.Cur[item.ID] = item
		d.Vers = append(d.Vers, &MemInsVersion{Ins: item})
		d.InsWrites++
		return InstrumentFakeRow(item)
	}
	return FakeRow{Err: errors.New("MemInstrumentDB: unexpected QueryRow: " + sql)}
}

func (d *MemInstrumentDB) Query(_ context.Context, sql string, args ...interface{}) (pgx.Rows, error) {
	d.Mu.Lock()
	defer d.Mu.Unlock()
	switch {
	case strings.HasPrefix(sql, "SELECT DISTINCT scope"):
		if d.Quest {
			d.pollIns()
		}
		var scopes []string
		for _, item := range d.Live() {
			if !slices.Contains(scopes, item.Scope) {
				scopes = append(scopes, item.Scope)
			}
		}
		slices.Sort(scopes)
		rows := make([][]any, len(scopes))
		for i, scope := range scopes {
			rows[i] = []any{scope}
		}
		return NewFakeRows(rows), nil
	case strings.Contains(sql, ", coalesce(is_deleted, false) FROM instrument"):
		if d.Quest {
			d.pollIns()
		}
		var picked []*MemInsVersion
		for _, v := range d.Vers {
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
		slices.SortStableFunc(picked, func(a, b *MemInsVersion) int {
			return cmp.Or(cmp.Compare(a.Ins.ID, b.Ins.ID), cmp.Compare(a.Ins.Ver, b.Ins.Ver))
		})
		rows := make([][]any, len(picked))
		for i, v := range picked {
			rows[i] = append(InstrumentRowValues(v.Ins), v.Deleted)
		}
		return NewFakeRows(rows), nil
	case strings.Contains(sql, "FROM symbol_alias") || strings.Contains(sql, "FROM (SELECT * FROM symbol_alias_q"):
		if d.Quest {
			d.pollAlias()
		}
		var rows [][]any
		for _, a := range d.LiveAliases() {
			if len(args) == 1 && a.Source != args[0].(string) {
				continue
			}
			if want := memSidFilter(sql); want != nil && !want[a.Sid] {
				continue
			}
			rows = append(rows, []any{a.Sid, a.Source, a.RawID, a.StartMs, a.EndMs})
		}
		return NewFakeRows(rows), nil
	case strings.Contains(sql, "FROM (SELECT * FROM instrument_q") || strings.Contains(sql, " FROM instrument"):
		if d.Quest {
			d.pollIns()
		}
		if strings.Contains(sql, "GROUP BY scope, asset") {
			counts := map[[2]string]int64{}
			for _, item := range d.Live() {
				counts[[2]string{item.Scope, item.Asset}]++
			}
			keys := make([][2]string, 0, len(counts))
			for k := range counts {
				keys = append(keys, k)
			}
			sort.Slice(keys, func(i, j int) bool {
				if keys[i][0] != keys[j][0] {
					return keys[i][0] < keys[j][0]
				}
				return keys[i][1] < keys[j][1]
			})
			var rows [][]any
			for _, k := range keys {
				rows = append(rows, []any{k[0], k[1], counts[k]})
			}
			return NewFakeRows(rows), nil
		}
		wantSids := memSidFilter(sql)
		var rows [][]any
		for _, item := range d.Live() {
			if len(args) == 1 && item.Scope != args[0].(string) {
				continue
			}
			if wantSids != nil && !wantSids[item.ID] {
				continue
			}
			rows = append(rows, InstrumentRowValues(item))
		}
		d.RowsRead += len(rows)
		return NewFakeRows(rows), nil
	}
	return nil, errors.New("MemInstrumentDB: unexpected Query: " + sql)
}

func (d *MemInstrumentDB) CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error) {
	return 0, errors.New("MemInstrumentDB: unexpected CopyFrom")
}

// seedLegacyMaster stores the carried-over rows and their venue aliases, the way the migration does.
func SeedLegacyMaster(db *MemInstrumentDB, rows ...*orm.Instrument) {
	db.Seed(rows...)
	for _, row := range rows {
		db.SeedAliases(orm.SymbolAlias{Sid: row.ID, Source: "binance", RawID: row.Symbol})
	}
}

// ShowPending makes every written row of the in-memory QuestDB master visible (the WAL caught up).
func (d *MemInstrumentDB) ShowPending() {
	d.Mu.Lock()
	defer d.Mu.Unlock()
	for _, v := range d.Vers {
		v.Wait = 0
	}
	for _, v := range d.AliasVers {
		v.Wait = 0
	}
}

var memSidFilterRe = regexp.MustCompile(`sid IN \(([0-9,]+)\)`)

// memSidFilter parses the keyed sid list of an instrument read (nil = no sid filter).
func memSidFilter(sql string) map[int32]bool {
	m := memSidFilterRe.FindStringSubmatch(sql)
	if m == nil {
		return nil
	}
	out := map[int32]bool{}
	for _, f := range strings.Split(m[1], ",") {
		if n, err := strconv.ParseInt(f, 10, 32); err == nil {
			out[int32(n)] = true
		}
	}
	return out
}
