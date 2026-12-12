package orm

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/orm/qdbx"
	"github.com/banbox/banexg"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type adjFakeFactor struct {
	ts      time.Time
	row     AdjFactor
	deleted bool
}

type adjFakeAction struct {
	ts  time.Time
	row corpActionRow
}

// adjFakeDB emulates adj_factors / corp_action of either backend. On QuestDB the tables keep every version and
// inserted versions stay invisible until the max(ts) probe of their table has been asked applyAfter times (never
// when applyAfter < 0), which is how a WAL table behaves between commit and apply.
type adjFakeDB struct {
	quest bool

	factors, pendingFactors []adjFakeFactor
	actions, pendingActions []adjFakeAction

	applyAfter                 int
	factorProbes, actionProbes int
	walLag                     map[string]int // table -> polls that still report unapplied transactions
	walSuspended               map[string]bool
	walProbes                  map[string]int

	// other answers the queries of tables this fake does not hold (bar tables), nil: such a query is an error.
	other func(sql string, args ...any) (pgx.Rows, error)

	stampReads, sidSetReads, lineReads int
	failExec                           error
	log                                []string // "exec <table>" in call order
	seq                                int64
}

func newAdjFakeDB(quest bool) *adjFakeDB {
	return &adjFakeDB{quest: quest, walLag: map[string]int{}, walSuspended: map[string]bool{}, walProbes: map[string]int{}}
}

// apply makes every pending QuestDB version visible, as the WAL apply job eventually does.
func (db *adjFakeDB) apply() {
	db.factors, db.pendingFactors = append(db.factors, db.pendingFactors...), nil
	db.actions, db.pendingActions = append(db.actions, db.pendingActions...), nil
}

func (db *adjFakeDB) nextTS() time.Time {
	db.seq++
	return time.UnixMicro(db.seq)
}

func (db *adjFakeDB) execs(table string) int {
	n := 0
	for _, entry := range db.log {
		if entry == "exec "+table {
			n++
		}
	}
	return n
}

// liveFactors is what a reader sees: the newest visible version of every key, tombstones dropped.
func (db *adjFakeDB) liveFactors() []AdjFactor {
	type key struct {
		sid, sub int32
		start    int64
	}
	latest := map[key]adjFakeFactor{}
	for _, v := range db.factors {
		k := key{v.row.Sid, v.row.SubID, v.row.StartMs}
		if !v.ts.Before(latest[k].ts) {
			latest[k] = v
		}
	}
	var out []AdjFactor
	for _, v := range latest {
		if !v.deleted {
			out = append(out, v.row)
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
	latest := map[CorpActionKey]adjFakeAction{}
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
func (db *adjFakeDB) actionVersions(sid int32, key CorpActionKey) int {
	n := 0
	for _, v := range append(append([]adjFakeAction(nil), db.actions...), db.pendingActions...) {
		if v.row.Sid == sid && v.row.Key() == key {
			n++
		}
	}
	return n
}

func adjFakeRowLiterals(sql string) []string {
	return strings.Split(sql[strings.Index(sql, "VALUES ")+len("VALUES "):], "),(")
}

func (db *adjFakeDB) Exec(_ context.Context, sql string, args ...interface{}) (pgconn.CommandTag, error) {
	if strings.HasPrefix(sql, "SELECT pg_advisory_xact_lock") {
		return pgconn.CommandTag{}, nil
	}
	if db.failExec != nil {
		return pgconn.CommandTag{}, db.failExec
	}
	switch {
	case strings.HasPrefix(sql, "INSERT INTO "+adjFactorTableQ+" (ts,sid,sub_id,start_ms,factor,share,is_deleted)"):
		db.log = append(db.log, "exec "+adjFactorTableQ)
		rows := adjFakeRowLiterals(sql)
		if !db.quest || len(rows)*6 != len(args) {
			return pgconn.CommandTag{}, errors.New("factor insert: rows and arguments do not match")
		}
		for i, row := range rows {
			lits := strings.Split(strings.Trim(row, "()"), ",")
			db.pendingFactors = append(db.pendingFactors, adjFakeFactor{ts: args[i*6].(time.Time), deleted: lits[len(lits)-1] == "true",
				row: AdjFactor{Sid: args[i*6+1].(int32), SubID: args[i*6+2].(int32), StartMs: args[i*6+3].(int64),
					Factor: args[i*6+4].(float64), Share: args[i*6+5].(float64)}})
		}
	case strings.HasPrefix(sql, "INSERT INTO "+adjFactorTablePg+" (sid, sub_id, start_ms, factor, share)"):
		db.log = append(db.log, "exec "+adjFactorTablePg)
		if db.quest {
			return pgconn.CommandTag{}, errors.New("PostgreSQL statement on QuestDB: " + sql)
		}
		var row AdjFactor
		upsert := strings.Contains(sql, "ON CONFLICT")
		if upsert {
			row = AdjFactor{Sid: args[0].(int32), SubID: args[1].(int32), StartMs: args[2].(int64), Factor: args[3].(float64), Share: args[4].(float64)}
		} else {
			row = AdjFactor{Sid: args[0].(int32), StartMs: args[1].(int64), Factor: args[2].(float64), Share: args[3].(float64)}
		}
		for _, cur := range db.liveFactors() {
			if cur.Sid == row.Sid && cur.SubID == row.SubID && cur.StartMs == row.StartMs && !upsert {
				return pgconn.CommandTag{}, errors.New("duplicate key value violates unique constraint adj_factors_pkey")
			}
		}
		db.factors = append(db.factors, adjFakeFactor{ts: db.nextTS(), row: row})
	case strings.HasPrefix(sql, "DELETE FROM "+adjFactorTablePg+" WHERE (sid = $1 OR sub_id = $1)"):
		db.log = append(db.log, "exec "+adjFactorTablePg)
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
				db.factors = append(db.factors, adjFakeFactor{ts: db.nextTS(), row: cur, deleted: true})
			}
		}
	case strings.HasPrefix(sql, "INSERT INTO "+corpActionTableQ+" (ts,sid,ex_ms,type,ratio,cash,currency,pay_ms,is_deleted)"):
		db.log = append(db.log, "exec "+corpActionTableQ)
		rows := adjFakeRowLiterals(sql)
		if !db.quest || len(rows)*8 != len(args) {
			return pgconn.CommandTag{}, errors.New("action insert: rows and arguments do not match")
		}
		for i, row := range rows {
			lits := strings.Split(strings.Trim(row, "()"), ",")
			a := args[i*8:]
			db.pendingActions = append(db.pendingActions, adjFakeAction{ts: a[0].(time.Time), row: corpActionRow{
				CorpAction: CorpAction{Sid: a[1].(int32), ExMS: a[2].(int64), Type: a[3].(string), Ratio: a[4].(float64),
					Cash: a[5].(float64), Currency: a[6].(string), PayMS: a[7].(int64)}, deleted: lits[len(lits)-1] == "true"}})
		}
	case strings.HasPrefix(sql, "INSERT INTO "+corpActionTablePg+" (sid, ex_ms, type, ratio, cash, currency, pay_ms, is_deleted)"):
		db.log = append(db.log, "exec "+corpActionTablePg)
		if db.quest {
			return pgconn.CommandTag{}, errors.New("PostgreSQL statement on QuestDB: " + sql)
		}
		db.actions = append(db.actions, adjFakeAction{ts: db.nextTS(), row: corpActionRow{
			CorpAction: CorpAction{Sid: args[0].(int32), ExMS: args[1].(int64), Type: args[2].(string), Ratio: args[3].(float64),
				Cash: args[4].(float64), Currency: args[5].(string), PayMS: args[6].(int64)}, deleted: args[7].(bool)}})
	default:
		return pgconn.CommandTag{}, errors.New("unexpected Exec: " + sql)
	}
	return pgconn.CommandTag{}, nil
}

var (
	adjFakeLowerBound = regexp.MustCompile(`start_ms >= (\d+)`)
	adjFakeUpperBound = regexp.MustCompile(`start_ms < (\d+)`)
)

func (db *adjFakeDB) Query(_ context.Context, sql string, args ...interface{}) (pgx.Rows, error) {
	if db.other != nil && !strings.Contains(sql, adjFactorTablePg) && !strings.Contains(sql, corpActionTablePg) {
		return db.other(sql, args...)
	}
	if db.quest != (strings.Contains(sql, "LATEST BY") || strings.Contains(sql, "_q")) {
		return nil, errors.New("query does not match the backend: " + sql)
	}
	switch {
	case strings.HasPrefix(sql, "SELECT DISTINCT sid FROM "+adjFactorTablePg):
		db.sidSetReads++
		seen := map[int32]bool{}
		var rows [][]any
		for _, v := range db.factors { // tombstoned instruments included, like a plain DISTINCT over versions
			if !seen[v.row.Sid] && (db.quest || !v.deleted) {
				seen[v.row.Sid] = true
				rows = append(rows, []any{v.row.Sid})
			}
		}
		return newFakeRows(rows), nil
	case strings.HasPrefix(sql, "SELECT sid, sub_id, start_ms, factor, share"):
		db.lineReads++
		sid, related := args[0].(int32), strings.Contains(sql, "(sid = $1 OR sub_id = $1)")
		startMS, endMS := int64(0), int64(0)
		if m := adjFakeLowerBound.FindStringSubmatch(sql); m != nil {
			startMS, _ = strconv.ParseInt(m[1], 10, 64)
		}
		if m := adjFakeUpperBound.FindStringSubmatch(sql); m != nil {
			endMS, _ = strconv.ParseInt(m[1], 10, 64)
		}
		var rows [][]any
		for _, cur := range db.liveFactors() {
			if (cur.Sid == sid || (related && cur.SubID == sid)) && cur.StartMs >= startMS && (endMS == 0 || cur.StartMs < endMS) {
				rows = append(rows, []any{cur.Sid, cur.SubID, cur.StartMs, cur.Factor, cur.Share})
			}
		}
		return newFakeRows(rows), nil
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
		return newFakeRows(rows), nil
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
		for _, v := range db.factors {
			see(v.row.Sid, v.ts)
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
		return fakeRow{vals: []any{int64(7), writer, db.walSuspended[table]}}
	case strings.HasPrefix(sql, "SELECT coalesce(cast(max(ts) as long), 0) FROM"):
		return fakeRow{vals: []any{int64(0)}}
	case strings.HasPrefix(sql, "SELECT max(ts) FROM "+adjFactorTableQ+" WHERE sid = $1"):
		db.factorProbes++
		if db.applyAfter >= 0 && db.factorProbes > db.applyAfter {
			db.factors, db.pendingFactors = append(db.factors, db.pendingFactors...), nil
		}
		return fakeRow{vals: []any{db.maxTS(args[0].(int32), true)}}
	case strings.HasPrefix(sql, "SELECT max(ts) FROM "+corpActionTableQ+" WHERE sid = $1"):
		db.actionProbes++
		if db.applyAfter >= 0 && db.actionProbes > db.applyAfter {
			db.actions, db.pendingActions = append(db.actions, db.pendingActions...), nil
		}
		return fakeRow{vals: []any{db.maxTS(args[0].(int32), false)}}
	case strings.HasPrefix(sql, "SELECT count(), cast(max(ts) as long) FROM "+adjFactorTableQ),
		strings.HasPrefix(sql, "SELECT count(*)::bigint, sum(hashtext("):
		db.stampReads++
		if db.quest != strings.Contains(sql, adjFactorTableQ) {
			return fakeRow{err: errors.New("stamp query does not match the backend: " + sql)}
		}
		if db.quest {
			var maxTS any
			for _, v := range db.factors {
				if maxTS == nil || v.ts.UnixMicro() > maxTS.(int64) {
					maxTS = v.ts.UnixMicro()
				}
			}
			return fakeRow{vals: []any{int64(len(db.factors)), maxTS}}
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
		return fakeRow{vals: []any{int64(len(live)), sum}}
	}
	if db.other != nil {
		return fakeRow{vals: []any{int64(0)}}
	}
	return fakeRow{err: errors.New("unexpected QueryRow: " + sql)}
}

func (db *adjFakeDB) CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error) {
	panic("unexpected CopyFrom call")
}

// adjTestEnv is one runtime (catalog + query handle) on a fake database.
type adjTestEnv struct {
	db      *adjFakeDB
	storage *Storage
	catalog *Catalog
	q       *Queries
}

const adjTestNow = int64(1_760_000_000_000)

// adjPollScript is a visibility poll that checks at most checks times and never sleeps.
func adjPollScript(checks int) qdbx.PollFunc {
	return func(_ context.Context, _ qdbx.Window, check func() (bool, error)) (bool, error) {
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
	}
}

// newAdjTestEnv builds a runtime on a new fake database. waitChecks is the poll budget of every QuestDB wait;
// opts tune its Storage (hooks, tolerances).
func newAdjTestEnv(t *testing.T, quest bool, waitChecks int, opts ...StorageOption) *adjTestEnv {
	t.Helper()
	opts = append([]StorageOption{withVisibilityPoll(adjPollScript(waitChecks))}, opts...)
	return newAdjTestEnvOn(t, newAdjFakeDB(quest), opts...)
}

// newAdjTestEnvOn is another runtime (its own catalog and cache) on the same database.
func newAdjTestEnvOn(t *testing.T, db *adjFakeDB, opts ...StorageOption) *adjTestEnv {
	t.Helper()
	identity := fmt.Sprintf("test:%s:%p:%d", t.Name(), db, time.Now().UnixNano())
	if len(opts) == 0 {
		opts = []StorageOption{withVisibilityPoll(adjPollScript(5))}
	}
	storage := NewStorage(nil, db.quest, identity, opts...)
	storage.testDB = db
	allocator := NewSIDAllocatorForStorage(identity, "")
	t.Cleanup(func() {
		_ = os.RemoveAll(allocator.sharedReservationRoot())
		_ = os.RemoveAll(storage.ProcessLockRoot())
	})
	env := &adjTestEnv{db: db, storage: storage, catalog: NewCatalogWithStorage(storage, allocator, "test")}
	env.q = env.at(adjTestNow, false)
	return env
}

// at returns the runtime's query handle with the clock at nowMS, as a backtest or as a live process.
func (e *adjTestEnv) at(nowMS int64, backtest bool) *Queries {
	return e.storage.NewQueries(e.db).WithSeriesCatalog(e.catalog).WithKlineRuntimeOptions(KlineRuntimeOptions{
		NowMS: nowMS, ClockValid: true, Backtest: backtest, Live: !backtest, Storage: e.storage,
	})
}

func (e *adjTestEnv) instrument(t *testing.T, sid int32, symbol string) *Instrument {
	t.Helper()
	ins := &Instrument{ID: sid, Scope: "test", Asset: banexg.AssetStock, Kind: KindSpot, Symbol: symbol, Base: symbol, Quote: "CNY"}
	if err := e.catalog.CacheChecked(ins); err != nil {
		t.Fatal(err)
	}
	return e.catalog.BySID(sid)
}

func adjBothBackends(t *testing.T, run func(t *testing.T, quest bool)) {
	t.Helper()
	for _, quest := range []bool{true, false} {
		name := "timescaledb"
		if quest {
			name = "questdb"
		}
		t.Run(name, func(t *testing.T) { run(t, quest) })
	}
}
