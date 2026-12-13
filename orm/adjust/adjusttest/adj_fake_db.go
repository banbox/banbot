package adjusttest

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/adjust"
	"github.com/banbox/banbot/orm/ormtest"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// AdjFakeActionRow is a stored corp_action row of the fake: the action and whether it is a tombstone.
type AdjFakeActionRow struct {
	orm.CorpAction
	Deleted bool
}

type AdjFakeAction struct {
	Ts  time.Time
	Row AdjFakeActionRow
}

// AdjFakeDB emulates adj_factors / corp_action of either backend. On QuestDB the tables keep every version and
// inserted versions stay invisible until the max(ts) probe of their table has been asked applyAfter times (never
// when applyAfter < 0), which is how a WAL table behaves between commit and apply.
type AdjFakeDB struct {
	Quest bool

	Factors, PendingFactors []ormtest.AdjFakeFactor
	Actions, PendingActions []AdjFakeAction

	ApplyAfter                 int
	FactorProbes, ActionProbes int
	WalLag                     map[string]int // table -> polls that still report unapplied transactions
	WalSuspended               map[string]bool
	WalProbes                  map[string]int

	// other answers the queries of tables this fake does not hold (bar tables), nil: such a query is an error.
	Other func(sql string, args ...any) (pgx.Rows, error)

	StampReads, SidSetReads, LineReads int
	FailExec                           error
	Log                                []string // "exec <table>" in call order
	Seq                                int64
}

func NewAdjFakeDB(quest bool) *AdjFakeDB {
	return &AdjFakeDB{Quest: quest, WalLag: map[string]int{}, WalSuspended: map[string]bool{}, WalProbes: map[string]int{}}
}

// apply makes every pending QuestDB version visible, as the WAL apply job eventually does.
func (db *AdjFakeDB) Apply() {
	db.Factors, db.PendingFactors = append(db.Factors, db.PendingFactors...), nil
	db.Actions, db.PendingActions = append(db.Actions, db.PendingActions...), nil
}

func (db *AdjFakeDB) NextTS() time.Time {
	db.Seq++
	return time.UnixMicro(db.Seq)
}

func (db *AdjFakeDB) Execs(table string) int {
	n := 0
	for _, entry := range db.Log {
		if entry == "exec "+table {
			n++
		}
	}
	return n
}

// liveFactors is what a reader sees: the newest visible version of every key, tombstones dropped.
func (db *AdjFakeDB) LiveFactors() []orm.AdjFactor {
	type key struct {
		sid, sub int32
		start    int64
	}
	latest := map[key]ormtest.AdjFakeFactor{}
	for _, v := range db.Factors {
		k := key{v.Row.Sid, v.Row.SubID, v.Row.StartMs}
		if !v.Ts.Before(latest[k].Ts) {
			latest[k] = v
		}
	}
	var out []orm.AdjFactor
	for _, v := range latest {
		if !v.Deleted {
			out = append(out, v.Row)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].StartMs != out[j].StartMs {
			return out[i].StartMs < out[j].StartMs
		}
		return out[i].Sid < out[j].Sid
	})
	return out
}

func (db *AdjFakeDB) CurrentActions(sid int32) []AdjFakeActionRow {
	latest := map[orm.CorpActionKey]AdjFakeAction{}
	for _, v := range db.Actions {
		if v.Row.Sid == sid && !v.Ts.Before(latest[v.Row.Key()].Ts) {
			latest[v.Row.Key()] = v
		}
	}
	out := make([]AdjFakeActionRow, 0, len(latest))
	for _, v := range latest {
		out = append(out, v.Row)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].ExMS != out[j].ExMS {
			return out[i].ExMS < out[j].ExMS
		}
		return out[i].Type < out[j].Type
	})
	return out
}

// actionVersions counts the stored versions of one action key, visible or not.
func (db *AdjFakeDB) ActionVersions(sid int32, key orm.CorpActionKey) int {
	n := 0
	for _, v := range append(append([]AdjFakeAction(nil), db.Actions...), db.PendingActions...) {
		if v.Row.Sid == sid && v.Row.Key() == key {
			n++
		}
	}
	return n
}

func (db *AdjFakeDB) Exec(_ context.Context, sql string, args ...interface{}) (pgconn.CommandTag, error) {
	if strings.HasPrefix(sql, "SELECT pg_advisory_xact_lock") {
		return pgconn.CommandTag{}, nil
	}
	if db.FailExec != nil {
		return pgconn.CommandTag{}, db.FailExec
	}
	switch {
	case strings.HasPrefix(sql, "INSERT INTO "+adjust.AdjFactorTableQ+" (ts,sid,sub_id,start_ms,factor,share,is_deleted)"):
		db.Log = append(db.Log, "exec "+adjust.AdjFactorTableQ)
		rows := ormtest.AdjFakeRowLiterals(sql)
		if !db.Quest || len(rows)*6 != len(args) {
			return pgconn.CommandTag{}, errors.New("factor insert: rows and arguments do not match")
		}
		for i, row := range rows {
			lits := strings.Split(strings.Trim(row, "()"), ",")
			db.PendingFactors = append(db.PendingFactors, ormtest.AdjFakeFactor{Ts: args[i*6].(time.Time), Deleted: lits[len(lits)-1] == "true",
				Row: orm.AdjFactor{Sid: args[i*6+1].(int32), SubID: args[i*6+2].(int32), StartMs: args[i*6+3].(int64),
					Factor: args[i*6+4].(float64), Share: args[i*6+5].(float64)}})
		}
	case strings.HasPrefix(sql, "INSERT INTO "+adjust.AdjFactorTablePg+" (sid, sub_id, start_ms, factor, share)"):
		db.Log = append(db.Log, "exec "+adjust.AdjFactorTablePg)
		if db.Quest {
			return pgconn.CommandTag{}, errors.New("PostgreSQL statement on QuestDB: " + sql)
		}
		upsert := strings.Contains(sql, "ON CONFLICT")
		row := orm.AdjFactor{Sid: args[0].(int32), SubID: args[1].(int32), StartMs: args[2].(int64), Factor: args[3].(float64), Share: args[4].(float64)}
		for _, cur := range db.LiveFactors() {
			if cur.Sid == row.Sid && cur.SubID == row.SubID && cur.StartMs == row.StartMs && !upsert {
				return pgconn.CommandTag{}, errors.New("duplicate key value violates unique constraint adj_factors_pkey")
			}
		}
		db.Factors = append(db.Factors, ormtest.AdjFakeFactor{Ts: db.NextTS(), Row: row})
	case strings.HasPrefix(sql, "DELETE FROM "+adjust.AdjFactorTablePg+" WHERE (sid = $1 OR sub_id = $1)"):
		db.Log = append(db.Log, "exec "+adjust.AdjFactorTablePg)
		sid, startMS, endMS, next := args[0].(int32), int64(0), int64(0), 1
		if strings.Contains(sql, "start_ms >= $") {
			startMS = args[next].(int64)
			next++
		}
		if strings.Contains(sql, "start_ms < $") {
			endMS = args[next].(int64)
		}
		for _, cur := range db.LiveFactors() {
			if (cur.Sid == sid || cur.SubID == sid) && cur.StartMs >= startMS && (endMS == 0 || cur.StartMs < endMS) {
				db.Factors = append(db.Factors, ormtest.AdjFakeFactor{Ts: db.NextTS(), Row: cur, Deleted: true})
			}
		}
	case strings.HasPrefix(sql, "INSERT INTO "+ormStorage.CorpActionTableQ+" (ts,sid,ex_ms,type,ratio,cash,currency,pay_ms,is_deleted)"):
		db.Log = append(db.Log, "exec "+ormStorage.CorpActionTableQ)
		rows := ormtest.AdjFakeRowLiterals(sql)
		if !db.Quest || len(rows)*8 != len(args) {
			return pgconn.CommandTag{}, errors.New("action insert: rows and arguments do not match")
		}
		for i, row := range rows {
			lits := strings.Split(strings.Trim(row, "()"), ",")
			a := args[i*8:]
			db.PendingActions = append(db.PendingActions, AdjFakeAction{Ts: a[0].(time.Time), Row: AdjFakeActionRow{
				CorpAction: orm.CorpAction{Sid: a[1].(int32), ExMS: a[2].(int64), Type: a[3].(string), Ratio: a[4].(float64),
					Cash: a[5].(float64), Currency: a[6].(string), PayMS: a[7].(int64)}, Deleted: lits[len(lits)-1] == "true"}})
		}
	case strings.HasPrefix(sql, "INSERT INTO "+ormStorage.CorpActionTablePg+" (sid, ex_ms, type, ratio, cash, currency, pay_ms, is_deleted)"):
		db.Log = append(db.Log, "exec "+ormStorage.CorpActionTablePg)
		if db.Quest {
			return pgconn.CommandTag{}, errors.New("PostgreSQL statement on QuestDB: " + sql)
		}
		db.Actions = append(db.Actions, AdjFakeAction{Ts: db.NextTS(), Row: AdjFakeActionRow{
			CorpAction: orm.CorpAction{Sid: args[0].(int32), ExMS: args[1].(int64), Type: args[2].(string), Ratio: args[3].(float64),
				Cash: args[4].(float64), Currency: args[5].(string), PayMS: args[6].(int64)}, Deleted: args[7].(bool)}})
	default:
		return pgconn.CommandTag{}, errors.New("unexpected Exec: " + sql)
	}
	return pgconn.CommandTag{}, nil
}

func (db *AdjFakeDB) Query(_ context.Context, sql string, args ...interface{}) (pgx.Rows, error) {
	if db.Other != nil && !strings.Contains(sql, adjust.AdjFactorTablePg) && !strings.Contains(sql, ormStorage.CorpActionTablePg) {
		return db.Other(sql, args...)
	}
	if db.Quest != (strings.Contains(sql, "LATEST BY") || strings.Contains(sql, "_q")) {
		return nil, errors.New("query does not match the backend: " + sql)
	}
	switch {
	case strings.HasPrefix(sql, "SELECT DISTINCT sid FROM "+adjust.AdjFactorTablePg):
		db.SidSetReads++
		seen := map[int32]bool{}
		var rows [][]any
		for _, v := range db.Factors { // tombstoned instruments included, like a plain DISTINCT over versions
			if !seen[v.Row.Sid] && (db.Quest || !v.Deleted) {
				seen[v.Row.Sid] = true
				rows = append(rows, []any{v.Row.Sid})
			}
		}
		return ormtest.NewFakeRows(rows), nil
	case strings.HasPrefix(sql, "SELECT sid, sub_id, start_ms, factor, share"):
		db.LineReads++
		sid, related := args[0].(int32), strings.Contains(sql, "(sid = $1 OR sub_id = $1)")
		startMS, endMS := int64(0), int64(0)
		if m := ormtest.AdjFakeLowerBound.FindStringSubmatch(sql); m != nil {
			n, _ := strconv.Atoi(m[1])
			startMS = args[n-1].(int64)
		}
		if m := ormtest.AdjFakeUpperBound.FindStringSubmatch(sql); m != nil {
			n, _ := strconv.Atoi(m[1])
			endMS = args[n-1].(int64)
		}
		var rows [][]any
		for _, cur := range db.LiveFactors() {
			if (cur.Sid == sid || (related && cur.SubID == sid)) && cur.StartMs >= startMS && (endMS == 0 || cur.StartMs < endMS) {
				row := []any{cur.Sid, cur.SubID, cur.StartMs, cur.Factor, cur.Share}
				if db.Quest {
					row = append(row, false) // is_deleted: the fake returns live rows only
				}
				rows = append(rows, row)
			}
		}
		return ormtest.NewFakeRows(rows), nil
	case strings.HasPrefix(sql, "SELECT sid, ex_ms, type, ratio, cash, currency, pay_ms, is_deleted"):
		sid, startMS, endMS := args[0].(int32), int64(0), int64(0)
		if len(args) > 1 {
			startMS = args[1].(int64)
		}
		if len(args) > 2 {
			endMS = args[2].(int64)
		}
		var rows [][]any
		for _, cur := range db.CurrentActions(sid) {
			if cur.ExMS >= startMS && (endMS == 0 || cur.ExMS < endMS) {
				rows = append(rows, []any{cur.Sid, cur.ExMS, cur.Type, cur.Ratio, cur.Cash, cur.Currency, cur.PayMS, cur.Deleted})
			}
		}
		return ormtest.NewFakeRows(rows), nil
	}
	return nil, errors.New("unexpected Query: " + sql)
}

// maxTS is the newest visible version time of an instrument: nil (SQL NULL) when it has none.
func (db *AdjFakeDB) MaxTS(sid int32, factors bool) any {
	var maxTS any
	see := func(owner int32, ts time.Time) {
		if owner == sid && (maxTS == nil || ts.After(maxTS.(time.Time))) {
			maxTS = ts
		}
	}
	if factors {
		for _, v := range db.Factors {
			see(v.Row.Sid, v.Ts)
		}
	} else {
		for _, v := range db.Actions {
			see(v.Row.Sid, v.Ts)
		}
	}
	return maxTS
}

func (db *AdjFakeDB) QueryRow(_ context.Context, sql string, args ...interface{}) pgx.Row {
	switch {
	case strings.HasPrefix(sql, "SELECT sequencerTxn, writerTxn, suspended"):
		table := args[0].(string)
		db.WalProbes[table]++
		writer := int64(7)
		if db.WalLag[table] != 0 {
			if db.WalLag[table] > 0 {
				db.WalLag[table]--
			}
			writer = 6
		}
		return ormtest.FakeRow{Vals: []any{int64(7), writer, db.WalSuspended[table]}}
	case strings.HasPrefix(sql, "SELECT coalesce(cast(max(ts) as long), 0) FROM"):
		return ormtest.FakeRow{Vals: []any{int64(0)}}
	case strings.HasPrefix(sql, "SELECT max(ts) FROM "+adjust.AdjFactorTableQ+" WHERE sid = $1"):
		db.FactorProbes++
		if db.ApplyAfter >= 0 && db.FactorProbes > db.ApplyAfter {
			db.Factors, db.PendingFactors = append(db.Factors, db.PendingFactors...), nil
		}
		return ormtest.FakeRow{Vals: []any{db.MaxTS(args[0].(int32), true)}}
	case strings.HasPrefix(sql, "SELECT max(ts) FROM "+ormStorage.CorpActionTableQ+" WHERE sid = $1"):
		db.ActionProbes++
		if db.ApplyAfter >= 0 && db.ActionProbes > db.ApplyAfter {
			db.Actions, db.PendingActions = append(db.Actions, db.PendingActions...), nil
		}
		return ormtest.FakeRow{Vals: []any{db.MaxTS(args[0].(int32), false)}}
	case strings.HasPrefix(sql, "SELECT count(), cast(max(ts) as long) FROM "+adjust.AdjFactorTableQ),
		strings.HasPrefix(sql, "SELECT count(*)::bigint, sum(hashtext("):
		db.StampReads++
		if db.Quest != strings.Contains(sql, adjust.AdjFactorTableQ) {
			return ormtest.FakeRow{Err: errors.New("stamp query does not match the backend: " + sql)}
		}
		if db.Quest {
			var maxTS any
			for _, v := range db.Factors {
				if maxTS == nil || v.Ts.UnixMicro() > maxTS.(int64) {
					maxTS = v.Ts.UnixMicro()
				}
			}
			return ormtest.FakeRow{Vals: []any{int64(len(db.Factors)), maxTS}}
		}
		live := db.LiveFactors()
		var sum any
		if len(live) > 0 {
			total := int64(0)
			for _, row := range live {
				h := fnv.New32a()
				fmt.Fprintf(h, "%d:%d:%d:%v:%v", row.Sid, row.SubID, row.StartMs, row.Factor, row.Share)
				total += int64(h.Sum32())
			}
			sum = total
		}
		return ormtest.FakeRow{Vals: []any{int64(len(live)), sum}}
	}
	if db.Other != nil {
		return ormtest.FakeRow{Vals: []any{int64(0)}}
	}
	return ormtest.FakeRow{Err: errors.New("unexpected QueryRow: " + sql)}
}

func (db *AdjFakeDB) CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error) {
	panic("unexpected CopyFrom call")
}
