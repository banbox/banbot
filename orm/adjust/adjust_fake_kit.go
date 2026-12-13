package adjust

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type adjFakeAction struct {
	ts  time.Time
	row corpActionRow
}

// adjFakeDB emulates adj_factors / corp_action of either backend. On QuestDB the tables keep every version and
// inserted versions stay invisible until the max(ts) probe of their table has been asked applyAfter times (never
// when applyAfter < 0), which is how a WAL table behaves between commit and apply.
type adjFakeDB struct {
	quest bool

	Factors, PendingFactors []orm.AdjFakeFactor
	actions, pendingActions []adjFakeAction

	applyAfter                 int
	factorProbes, actionProbes int
	walLag                     map[string]int // table -> polls that still report unapplied transactions
	walSuspended               map[string]bool
	walProbes                  map[string]int

	// other answers the queries of tables this fake does not hold (bar tables), nil: such a query is an error.
	Other func(sql string, args ...any) (pgx.Rows, error)

	stampReads, sidSetReads, lineReads int
	failExec                           error
	Log                                []string // "exec <table>" in call order
	seq                                int64
}

func newAdjFakeDB(quest bool) *adjFakeDB {
	return &adjFakeDB{quest: quest, walLag: map[string]int{}, walSuspended: map[string]bool{}, walProbes: map[string]int{}}
}

// apply makes every pending QuestDB version visible, as the WAL apply job eventually does.
func (db *adjFakeDB) apply() {
	db.Factors, db.PendingFactors = append(db.Factors, db.PendingFactors...), nil
	db.actions, db.pendingActions = append(db.actions, db.pendingActions...), nil
}

func (db *adjFakeDB) nextTS() time.Time {
	db.seq++
	return time.UnixMicro(db.seq)
}

func (db *adjFakeDB) Execs(table string) int {
	n := 0
	for _, entry := range db.Log {
		if entry == "exec "+table {
			n++
		}
	}
	return n
}

// liveFactors is what a reader sees: the newest visible version of every key, tombstones dropped.
func (db *adjFakeDB) liveFactors() []orm.AdjFactor {
	type key struct {
		sid, sub int32
		start    int64
	}
	latest := map[key]orm.AdjFakeFactor{}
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

func (db *adjFakeDB) currentActions(sid int32) []corpActionRow {
	latest := map[orm.CorpActionKey]adjFakeAction{}
	for _, v := range db.actions {
		if v.row.Sid == sid && !v.ts.Before(latest[v.row.Key()].ts) {
			latest[v.row.Key()] = v
		}
	}
	out := make([]corpActionRow, 0, len(latest))
	for _, v := range latest {
		out = append(out, v.row)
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
func (db *adjFakeDB) actionVersions(sid int32, key orm.CorpActionKey) int {
	n := 0
	for _, v := range append(append([]adjFakeAction(nil), db.actions...), db.pendingActions...) {
		if v.row.Sid == sid && v.row.Key() == key {
			n++
		}
	}
	return n
}

func (db *adjFakeDB) Exec(_ context.Context, sql string, args ...interface{}) (pgconn.CommandTag, error) {
	if strings.HasPrefix(sql, "SELECT pg_advisory_xact_lock") {
		return pgconn.CommandTag{}, nil
	}
	if db.failExec != nil {
		return pgconn.CommandTag{}, db.failExec
	}
	switch {
	case strings.HasPrefix(sql, "INSERT INTO "+AdjFactorTableQ+" (ts,sid,sub_id,start_ms,factor,share,is_deleted)"):
		db.Log = append(db.Log, "exec "+AdjFactorTableQ)
		rows := orm.AdjFakeRowLiterals(sql)
		if !db.quest || len(rows)*6 != len(args) {
			return pgconn.CommandTag{}, errors.New("factor insert: rows and arguments do not match")
		}
		for i, row := range rows {
			lits := strings.Split(strings.Trim(row, "()"), ",")
			db.PendingFactors = append(db.PendingFactors, orm.AdjFakeFactor{Ts: args[i*6].(time.Time), Deleted: lits[len(lits)-1] == "true",
				Row: orm.AdjFactor{Sid: args[i*6+1].(int32), SubID: args[i*6+2].(int32), StartMs: args[i*6+3].(int64),
					Factor: args[i*6+4].(float64), Share: args[i*6+5].(float64)}})
		}
	case strings.HasPrefix(sql, "INSERT INTO "+AdjFactorTablePg+" (sid, sub_id, start_ms, factor, share)"):
		db.Log = append(db.Log, "exec "+AdjFactorTablePg)
		if db.quest {
			return pgconn.CommandTag{}, errors.New("PostgreSQL statement on QuestDB: " + sql)
		}
		upsert := strings.Contains(sql, "ON CONFLICT")
		row := orm.AdjFactor{Sid: args[0].(int32), SubID: args[1].(int32), StartMs: args[2].(int64), Factor: args[3].(float64), Share: args[4].(float64)}
		for _, cur := range db.liveFactors() {
			if cur.Sid == row.Sid && cur.SubID == row.SubID && cur.StartMs == row.StartMs && !upsert {
				return pgconn.CommandTag{}, errors.New("duplicate key value violates unique constraint adj_factors_pkey")
			}
		}
		db.Factors = append(db.Factors, orm.AdjFakeFactor{Ts: db.nextTS(), Row: row})
	case strings.HasPrefix(sql, "DELETE FROM "+AdjFactorTablePg+" WHERE (sid = $1 OR sub_id = $1)"):
		db.Log = append(db.Log, "exec "+AdjFactorTablePg)
		sid, startMS, endMS, next := args[0].(int32), int64(0), int64(0), 1
		if strings.Contains(sql, "start_ms >= $") {
			startMS = args[next].(int64)
			next++
		}
		if strings.Contains(sql, "start_ms < $") {
			endMS = args[next].(int64)
		}
		for _, cur := range db.liveFactors() {
			if (cur.Sid == sid || cur.SubID == sid) && cur.StartMs >= startMS && (endMS == 0 || cur.StartMs < endMS) {
				db.Factors = append(db.Factors, orm.AdjFakeFactor{Ts: db.nextTS(), Row: cur, Deleted: true})
			}
		}
	case strings.HasPrefix(sql, "INSERT INTO "+ormStorage.CorpActionTableQ+" (ts,sid,ex_ms,type,ratio,cash,currency,pay_ms,is_deleted)"):
		db.Log = append(db.Log, "exec "+ormStorage.CorpActionTableQ)
		rows := orm.AdjFakeRowLiterals(sql)
		if !db.quest || len(rows)*8 != len(args) {
			return pgconn.CommandTag{}, errors.New("action insert: rows and arguments do not match")
		}
		for i, row := range rows {
			lits := strings.Split(strings.Trim(row, "()"), ",")
			a := args[i*8:]
			db.pendingActions = append(db.pendingActions, adjFakeAction{ts: a[0].(time.Time), row: corpActionRow{
				CorpAction: orm.CorpAction{Sid: a[1].(int32), ExMS: a[2].(int64), Type: a[3].(string), Ratio: a[4].(float64),
					Cash: a[5].(float64), Currency: a[6].(string), PayMS: a[7].(int64)}, deleted: lits[len(lits)-1] == "true"}})
		}
	case strings.HasPrefix(sql, "INSERT INTO "+ormStorage.CorpActionTablePg+" (sid, ex_ms, type, ratio, cash, currency, pay_ms, is_deleted)"):
		db.Log = append(db.Log, "exec "+ormStorage.CorpActionTablePg)
		if db.quest {
			return pgconn.CommandTag{}, errors.New("PostgreSQL statement on QuestDB: " + sql)
		}
		db.actions = append(db.actions, adjFakeAction{ts: db.nextTS(), row: corpActionRow{
			CorpAction: orm.CorpAction{Sid: args[0].(int32), ExMS: args[1].(int64), Type: args[2].(string), Ratio: args[3].(float64),
				Cash: args[4].(float64), Currency: args[5].(string), PayMS: args[6].(int64)}, deleted: args[7].(bool)}})
	default:
		return pgconn.CommandTag{}, errors.New("unexpected Exec: " + sql)
	}
	return pgconn.CommandTag{}, nil
}

func (db *adjFakeDB) Query(_ context.Context, sql string, args ...interface{}) (pgx.Rows, error) {
	if db.Other != nil && !strings.Contains(sql, AdjFactorTablePg) && !strings.Contains(sql, ormStorage.CorpActionTablePg) {
		return db.Other(sql, args...)
	}
	if db.quest != (strings.Contains(sql, "LATEST BY") || strings.Contains(sql, "_q")) {
		return nil, errors.New("query does not match the backend: " + sql)
	}
	switch {
	case strings.HasPrefix(sql, "SELECT DISTINCT sid FROM "+AdjFactorTablePg):
		db.sidSetReads++
		seen := map[int32]bool{}
		var rows [][]any
		for _, v := range db.Factors { // tombstoned instruments included, like a plain DISTINCT over versions
			if !seen[v.Row.Sid] && (db.quest || !v.Deleted) {
				seen[v.Row.Sid] = true
				rows = append(rows, []any{v.Row.Sid})
			}
		}
		return orm.NewFakeRows(rows), nil
	case strings.HasPrefix(sql, "SELECT sid, sub_id, start_ms, factor, share"):
		db.lineReads++
		sid, related := args[0].(int32), strings.Contains(sql, "(sid = $1 OR sub_id = $1)")
		startMS, endMS := int64(0), int64(0)
		if m := orm.AdjFakeLowerBound.FindStringSubmatch(sql); m != nil {
			n, _ := strconv.Atoi(m[1])
			startMS = args[n-1].(int64)
		}
		if m := orm.AdjFakeUpperBound.FindStringSubmatch(sql); m != nil {
			n, _ := strconv.Atoi(m[1])
			endMS = args[n-1].(int64)
		}
		var rows [][]any
		for _, cur := range db.liveFactors() {
			if (cur.Sid == sid || (related && cur.SubID == sid)) && cur.StartMs >= startMS && (endMS == 0 || cur.StartMs < endMS) {
				row := []any{cur.Sid, cur.SubID, cur.StartMs, cur.Factor, cur.Share}
				if db.quest {
					row = append(row, false) // is_deleted: the fake returns live rows only
				}
				rows = append(rows, row)
			}
		}
		return orm.NewFakeRows(rows), nil
	case strings.HasPrefix(sql, "SELECT sid, ex_ms, type, ratio, cash, currency, pay_ms, is_deleted"):
		sid, startMS, endMS := args[0].(int32), int64(0), int64(0)
		if len(args) > 1 {
			startMS = args[1].(int64)
		}
		if len(args) > 2 {
			endMS = args[2].(int64)
		}
		var rows [][]any
		for _, cur := range db.currentActions(sid) {
			if cur.ExMS >= startMS && (endMS == 0 || cur.ExMS < endMS) {
				rows = append(rows, []any{cur.Sid, cur.ExMS, cur.Type, cur.Ratio, cur.Cash, cur.Currency, cur.PayMS, cur.deleted})
			}
		}
		return orm.NewFakeRows(rows), nil
	}
	return nil, errors.New("unexpected Query: " + sql)
}

// maxTS is the newest visible version time of an instrument: nil (SQL NULL) when it has none.
func (db *adjFakeDB) maxTS(sid int32, factors bool) any {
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
		for _, v := range db.actions {
			see(v.row.Sid, v.ts)
		}
	}
	return maxTS
}

func (db *adjFakeDB) QueryRow(_ context.Context, sql string, args ...interface{}) pgx.Row {
	switch {
	case strings.HasPrefix(sql, "SELECT sequencerTxn, writerTxn, suspended"):
		table := args[0].(string)
		db.walProbes[table]++
		writer := int64(7)
		if db.walLag[table] != 0 {
			if db.walLag[table] > 0 {
				db.walLag[table]--
			}
			writer = 6
		}
		return orm.FakeRow{Vals: []any{int64(7), writer, db.walSuspended[table]}}
	case strings.HasPrefix(sql, "SELECT coalesce(cast(max(ts) as long), 0) FROM"):
		return orm.FakeRow{Vals: []any{int64(0)}}
	case strings.HasPrefix(sql, "SELECT max(ts) FROM "+AdjFactorTableQ+" WHERE sid = $1"):
		db.factorProbes++
		if db.applyAfter >= 0 && db.factorProbes > db.applyAfter {
			db.Factors, db.PendingFactors = append(db.Factors, db.PendingFactors...), nil
		}
		return orm.FakeRow{Vals: []any{db.maxTS(args[0].(int32), true)}}
	case strings.HasPrefix(sql, "SELECT max(ts) FROM "+ormStorage.CorpActionTableQ+" WHERE sid = $1"):
		db.actionProbes++
		if db.applyAfter >= 0 && db.actionProbes > db.applyAfter {
			db.actions, db.pendingActions = append(db.actions, db.pendingActions...), nil
		}
		return orm.FakeRow{Vals: []any{db.maxTS(args[0].(int32), false)}}
	case strings.HasPrefix(sql, "SELECT count(), cast(max(ts) as long) FROM "+AdjFactorTableQ),
		strings.HasPrefix(sql, "SELECT count(*)::bigint, sum(hashtext("):
		db.stampReads++
		if db.quest != strings.Contains(sql, AdjFactorTableQ) {
			return orm.FakeRow{Err: errors.New("stamp query does not match the backend: " + sql)}
		}
		if db.quest {
			var maxTS any
			for _, v := range db.Factors {
				if maxTS == nil || v.Ts.UnixMicro() > maxTS.(int64) {
					maxTS = v.Ts.UnixMicro()
				}
			}
			return orm.FakeRow{Vals: []any{int64(len(db.Factors)), maxTS}}
		}
		live := db.liveFactors()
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
		return orm.FakeRow{Vals: []any{int64(len(live)), sum}}
	}
	if db.Other != nil {
		return orm.FakeRow{Vals: []any{int64(0)}}
	}
	return orm.FakeRow{Err: errors.New("unexpected QueryRow: " + sql)}
}

func (db *adjFakeDB) CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error) {
	panic("unexpected CopyFrom call")
}

// adjTestEnv is one runtime (catalog + query handle) on a fake database.
type AdjTestEnv struct {
	Db      *adjFakeDB
	Storage *ormStorage.Storage
	Catalog *catalog.Catalog
	Q       *ormStorage.Queries
}

// newAdjTestEnv builds a runtime on a new fake database. waitChecks is the poll budget of every QuestDB wait;
// opts tune its Storage (hooks, tolerances).
func NewAdjTestEnv(t *testing.T, quest bool, waitChecks int, opts ...ormStorage.StorageOption) *AdjTestEnv {
	t.Helper()
	opts = append([]ormStorage.StorageOption{ormStorage.WithVisibilityPoll(orm.AdjPollScript(waitChecks))}, opts...)
	return newAdjTestEnvOn(t, newAdjFakeDB(quest), opts...)
}

// newAdjTestEnvOn is another runtime (its own catalog and cache) on the same database.
func newAdjTestEnvOn(t *testing.T, db *adjFakeDB, opts ...ormStorage.StorageOption) *AdjTestEnv {
	t.Helper()
	identity := fmt.Sprintf("test:%s:%p:%d", t.Name(), db, time.Now().UnixNano())
	if len(opts) == 0 {
		opts = []ormStorage.StorageOption{ormStorage.WithVisibilityPoll(orm.AdjPollScript(5))}
	}
	storage := ormStorage.NewStorage(nil, db.quest, identity, opts...)
	storage.TestDB = db
	allocator := catalog.NewSIDAllocatorForStorage(identity, "")
	t.Cleanup(func() {
		_ = os.RemoveAll(allocator.SharedReservationRoot())
		_ = os.RemoveAll(storage.ProcessLockRoot())
	})
	env := &AdjTestEnv{Db: db, Storage: storage, Catalog: catalog.NewCatalogWithStorage(storage, allocator, "test")}
	env.Q = env.At(orm.AdjTestNow, false)
	return env
}

// at returns the runtime's query handle with the clock at nowMS, as a backtest or as a live process.
func (e *AdjTestEnv) At(nowMS int64, backtest bool) *ormStorage.Queries {
	return catalog.On(e.Storage.NewQueries(e.Db)).WithSeriesCatalog(e.Catalog).WithKlineRuntimeOptions(ormStorage.KlineRuntimeOptions{
		NowMS: nowMS, ClockValid: true, Backtest: backtest, Live: !backtest, Storage: e.Storage,
	})
}

func (e *AdjTestEnv) Instrument(t *testing.T, sid int32, symbol string) *orm.Instrument {
	t.Helper()
	ins := &orm.Instrument{ID: sid, Scope: "test", Asset: banexg.AssetStock, Kind: orm.KindSpot, Symbol: symbol, Base: symbol, Quote: "CNY"}
	if err := e.Catalog.CacheChecked(ins); err != nil {
		t.Fatal(err)
	}
	return e.Catalog.BySID(sid)
}
