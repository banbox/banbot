package goods

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/testutil"
	"github.com/banbox/banbot/orm/fin"
	"github.com/banbox/banbot/orm/refdata"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/rtenv"
)

// The TestRealDB* tests run the reference-data filters against real servers through the production schema path
// (orm.OpenStorage + EnsureSchema), see orm/realdb_integration_test.go for the environment:
//
//	BANBOT_TEST_INTEGRATION=1 BANBOT_TEST_QDB_URL=... BANBOT_TEST_PG_URL=... go test -count=1 -run TestRealDB ./goods/
//
// They write memberships under groups and fundamentals under sids unique to the run and never drop or truncate.

func realDBStorage(t *testing.T, env, dbType string) *ormStorage.Storage {
	t.Helper()
	testutil.RequireIntegration(t)
	url := os.Getenv(env)
	if url == "" {
		t.Skipf("set %s to run this test against a real %s", env, dbType)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	dataDir := filepath.Join(os.TempDir(), "banbot-realdb")
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if resolved, err := filepath.EvalSymlinks(dataDir); err == nil {
		dataDir = resolved
	}
	dbCfg := &config.DatabaseConfig{Url: url, DbType: dbType, AutoCreate: true, MaxPoolSize: 10}
	storage, err := ormStorage.OpenStorage(ctx, dbCfg, dataDir)
	if err != nil {
		t.Fatalf("open %s: %v", dbType, err)
	}
	t.Cleanup(storage.Close)
	if err := storage.EnsureSchema(ctx, dbCfg); err != nil {
		t.Fatalf("ensure %s schema: %v", dbType, err)
	}
	return storage
}

func TestRealDBQuestReferenceFilters(t *testing.T) {
	realDBReferenceFilters(t, realDBStorage(t, "BANBOT_TEST_QDB_URL", "questdb"))
}

func TestRealDBTimescaleReferenceFilters(t *testing.T) {
	realDBReferenceFilters(t, realDBStorage(t, "BANBOT_TEST_PG_URL", "timescale"))
}

func realDBReferenceFilters(t *testing.T, storage *ormStorage.Storage) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	q, conn, connErr := storage.Conn(ctx)
	if connErr != nil {
		t.Fatal(connErr)
	}
	defer conn.Release()

	now := time.Now()
	run := strconv.FormatInt(now.UnixNano(), 36)
	base := int32(1_200_000_000 + now.UnixNano()/1000%800_000_000)
	sidA, sidB, sidC, sidD := base+1, base+2, base+3, base+4
	sids := map[string]int32{"A.SH": sidA, "B.SH": sidB, "C.SH": sidC, "D.SH": sidD}
	all := []string{"A.SH", "B.SH", "C.SH", "D.SH"}
	day0 := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixMilli()
	at := func(day int) int64 { return day0 + int64(day)*refDay }

	index, risk := refdata.IndexGroup("GDS"+run+".SH"), refdata.FlagGroup("st"+run)
	if err := refdata.On(q).SaveMemberships(ctx, []*refdata.Membership{
		{Group: index, Sid: sidA, StartMS: at(10)},
		{Group: index, Sid: sidB, StartMS: at(50)},                // added at day 50
		{Group: index, Sid: sidC, StartMS: at(10), EndMS: at(50)}, // removed at day 50
		{Group: index, Sid: sidD, StartMS: at(10)},
		{Group: risk, Sid: sidA, StartMS: at(30), EndMS: at(60)},
	}); err != nil {
		t.Fatal(err)
	}
	save := func(statement string, sid int32, rows ...*fin.FinRow) {
		t.Helper()
		for _, row := range rows {
			row.Sid = sid
		}
		if _, err := fin.On(q).SaveFinReports(ctx, statement, sid, rows, time.Now().UnixMilli()); err != nil {
			t.Fatal(err)
		}
	}
	val := func(day int, items map[string]float64) *fin.FinRow {
		return &fin.FinRow{PubMS: at(day), PeriodEnd: at(day - 1), Period: fin.FinPeriodDaily, Currency: "CNY", Items: items}
	}
	save(fin.FinValuation, sidA, val(40, map[string]float64{"market_cap": 1e9, "pe_ttm": 12}),
		val(45, map[string]float64{"market_cap": 10e9, "pe_ttm": 15}))
	save(fin.FinValuation, sidB, val(40, map[string]float64{"market_cap": 8e9, "pe_ttm": -3}),
		val(52, map[string]float64{"market_cap": 8e9, "pe_ttm": 55}))
	save(fin.FinValuation, sidC, val(20, map[string]float64{"market_cap": 6e9, "pe_ttm": 9}))
	// D has no valuation at all
	year := 365
	ttm := func(pubDay, endDay int, profit float64) *fin.FinRow {
		return &fin.FinRow{PubMS: at(pubDay), PeriodEnd: at(endDay), Period: fin.FinPeriodTTM, Currency: "CNY",
			Items: map[string]float64{"net_income": profit}}
	}
	save(fin.FinIncome, sidA, ttm(30-year, -year, 100), ttm(30, 0, 130))
	save(fin.FinIncome, sidB, ttm(30-year, -year, 100), ttm(48, 0, 150))

	catalog := refCatalog(t, sids)
	member := newTestFilter[*MembershipFilter](t, MembershipFilterName, map[string]interface{}{
		"include": []string{index}, "exclude": []string{risk}})
	bigCap := newTestFilter[*FundamentalFilter](t, FundamentalFilterName, map[string]interface{}{
		"statement": "valuation", "field": "market_cap", "min": 5e9})
	freshCap := newTestFilter[*FundamentalFilter](t, FundamentalFilterName, map[string]interface{}{
		"statement": "valuation", "field": "market_cap", "min": 5e9, "max_age": "10d"})
	pe := newTestFilter[*FundamentalFilter](t, FundamentalFilterName, map[string]interface{}{
		"statement": "valuation", "field": "pe_ttm", "min": 0, "max": 40, "missing": "keep"})
	growth := newTestFilter[*FundamentalFilter](t, FundamentalFilterName, map[string]interface{}{
		"statement": "income", "period": "ttm", "field": "net_income@yoy_growth", "min": 0.2, "sort": "desc", "limit": 1})

	// ---- back-test: the store is read once and every refresh answers for its own time ----
	refs := NewRefData()
	deps := &RuntimeDeps{
		Env:  &rtenv.Env{Core: core.NewStateWith(core.WithMode(core.ModeBacktest)), Symbols: catalog, Storage: storage, Config: config.WrapSnapshot(&config.Config{}, "")},
		Refs: refs}

	got, err := member.FilterRuntime(deps, all, at(29))
	wantPairs(t, "index members before the risk warning", got, err, "A.SH", "C.SH", "D.SH")
	got, err = member.FilterRuntime(deps, all, at(50)-1)
	wantPairs(t, "index members before the change", got, err, "C.SH", "D.SH")
	got, err = member.FilterRuntime(deps, all, at(50))
	wantPairs(t, "index members at the change", got, err, "B.SH", "D.SH")
	got, err = member.FilterRuntime(deps, all, at(60))
	wantPairs(t, "risk warning lifted", got, err, "A.SH", "B.SH", "D.SH")
	if len(refs.members) != 1 {
		t.Fatalf("membership loads cached = %d, want one index for the four refreshes", len(refs.members))
	}

	got, err = bigCap.FilterRuntime(deps, all, at(45)-1)
	wantPairs(t, "market cap before A's publication", got, err, "B.SH", "C.SH")
	first := refs.fins[finKey(fin.FinValuation, "")]
	if first == nil || first.toMS != at(45)-1+finLoadAheadMS {
		t.Fatalf("valuation window = %+v", first)
	}
	got, err = bigCap.FilterRuntime(deps, all, at(45))
	wantPairs(t, "market cap at A's publication", got, err, "A.SH", "B.SH", "C.SH")
	// with max_age 10d C's snapshot of day 20 is stale at day 45
	got, err = freshCap.FilterRuntime(deps, all, at(45))
	wantPairs(t, "fresh market cap", got, err, "A.SH", "B.SH")
	if refs.fins[finKey(fin.FinValuation, "")] != first {
		t.Fatal("refreshes inside the loaded window must not read the store again")
	}
	// another field of the same view is one reload that carries both fields
	got, err = pe.FilterRuntime(deps, all, at(51))
	wantPairs(t, "P/E range, unknown kept", got, err, "A.SH", "C.SH", "D.SH")
	got, err = pe.FilterRuntime(deps, all, at(52))
	wantPairs(t, "P/E range after B's snapshot", got, err, "A.SH", "C.SH", "D.SH")
	second := refs.fins[finKey(fin.FinValuation, "")]
	if second == first || len(second.fields) != 2 || len(second.sids) != 4 {
		t.Fatalf("reload for a new field = %+v", second)
	}
	got, err = bigCap.FilterRuntime(deps, all, at(52))
	wantPairs(t, "market cap from the joint load", got, err, "A.SH", "B.SH", "C.SH")
	if refs.fins[finKey(fin.FinValuation, "")] != second {
		t.Fatal("a field already loaded must not read the store again")
	}

	got, err = growth.FilterRuntime(deps, all, at(29))
	wantPairs(t, "growth before any current report", got, err)
	got, err = growth.FilterRuntime(deps, all, at(30))
	wantPairs(t, "growth after A's report", got, err, "A.SH")
	got, err = growth.FilterRuntime(deps, all, at(48))
	wantPairs(t, "growth after B's report", got, err, "B.SH")

	// without a runtime cache every refresh reads the store itself and answers the same
	bare := &RuntimeDeps{
		Env: &rtenv.Env{Core: core.NewStateWith(core.WithMode(core.ModeBacktest)), Symbols: catalog, Storage: storage, Config: config.WrapSnapshot(&config.Config{}, "")},
	}
	got, err = bigCap.FilterRuntime(bare, all, at(45)-1)
	wantPairs(t, "market cap without a cache", got, err, "B.SH", "C.SH")
	got, err = member.FilterRuntime(bare, all, at(50))
	wantPairs(t, "members without a cache", got, err, "B.SH", "D.SH")

	// ---- live: rows that arrive later are picked up once the recheck interval has passed ----
	liveRefs := NewRefData()
	live := &RuntimeDeps{
		Env:  &rtenv.Env{Core: &core.State{}, Symbols: catalog, Storage: storage, Config: config.WrapSnapshot(&config.Config{}, "")},
		Refs: liveRefs}
	t1 := at(70)
	got, err = bigCap.FilterRuntime(live, all, t1)
	wantPairs(t, "live market cap", got, err, "A.SH", "B.SH") // C's snapshot of day 20 is past the default age
	got, err = member.FilterRuntime(live, all, t1)
	wantPairs(t, "live members", got, err, "A.SH", "B.SH", "D.SH")

	save(fin.FinValuation, sidD, val(70, map[string]float64{"market_cap": 7e9, "pe_ttm": 11}))
	if err := refdata.On(q).SaveMemberships(ctx, []*refdata.Membership{{Group: risk, Sid: sidB, StartMS: at(69)}}); err != nil {
		t.Fatal(err)
	}
	got, err = bigCap.FilterRuntime(live, all, t1+refRecheckMS)
	wantPairs(t, "live market cap after new rows", got, err, "A.SH", "B.SH", "D.SH")
	got, err = member.FilterRuntime(live, all, t1+refRecheckMS)
	wantPairs(t, "live members after new rows", got, err, "A.SH", "D.SH")
	// the back-test cache keeps the snapshot of its run
	got, err = bigCap.FilterRuntime(deps, all, at(70))
	wantPairs(t, "back-test snapshot", got, err, "A.SH", "B.SH")
}
