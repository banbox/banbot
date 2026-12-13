package runner

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/banbox/banbot/orm/schemas"

	"github.com/banbox/banbot/config"
	fcore "github.com/banbox/banbot/factor/core"
	"github.com/banbox/banbot/factor/expr"
	finputs "github.com/banbox/banbot/factor/inputs"
	fpanel "github.com/banbox/banbot/factor/panel"
	"github.com/banbox/banbot/factor/research"
	fstore "github.com/banbox/banbot/factor/store"
	"github.com/banbox/banbot/internal/testutil"
	"github.com/banbox/banbot/orm"
	ormFin "github.com/banbox/banbot/orm/fin"
	"github.com/banbox/banbot/orm/refdata"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg/errs"
)

const sideHour = int64(3_600_000)

// memoryFin is a FinQueries over in-memory rows, the seam below the production loader.
type memoryFin struct {
	rows  map[string][]*ormFin.FinRow
	loads []ormFin.FinLoadOptions
	fail  bool
}

func (m *memoryFin) LoadFinTimelines(_ context.Context, opts ormFin.FinLoadOptions) (map[int32]*ormFin.FinTimeline, *errs.Error) {
	if m.fail {
		return nil, errs.NewMsg(errs.CodeRunTime, "storage is down")
	}
	m.loads = append(m.loads, opts)
	bySid := map[int32][]*ormFin.FinRow{}
	for _, row := range m.rows[opts.Statement] {
		if (len(opts.Sids) == 0 || slices.Contains(opts.Sids, row.Sid)) && (opts.ToMS == 0 || row.PubMS <= opts.ToMS) {
			bySid[row.Sid] = append(bySid[row.Sid], row)
		}
	}
	out := map[int32]*ormFin.FinTimeline{}
	for sid, rows := range bySid {
		tl, err := ormFin.BuildFinTimeline(sid, opts.Statement, opts.Period, opts.Fields, rows)
		if err != nil {
			return nil, errs.New(errs.CodeRunTime, err)
		}
		out[sid] = tl
	}
	return out, nil
}

func (m *memoryFin) GetFinFingerprint(_ context.Context, statement string, fromMS, toMS int64) (ormFin.FinFingerprint, *errs.Error) {
	var fp ormFin.FinFingerprint
	if m.fail {
		return fp, errs.NewMsg(errs.CodeRunTime, "storage is down")
	}
	for _, row := range m.rows[statement] {
		if row.PubMS >= fromMS && (toMS == 0 || row.PubMS < toMS) {
			fp.Rows++
			fp.LastPubMS = max(fp.LastPubMS, row.PubMS)
		}
	}
	return fp, nil
}

func (m *memoryFin) FinPublishedBetween(_ context.Context, statement string, fromMS, toMS int64) ([]int32, *errs.Error) {
	if m.fail {
		return nil, errs.NewMsg(errs.CodeRunTime, "storage is down")
	}
	var sids []int32
	for _, row := range m.rows[statement] {
		if row.PubMS >= fromMS && (toMS == 0 || row.PubMS < toMS) && !slices.Contains(sids, row.Sid) {
			sids = append(sids, row.Sid)
		}
	}
	slices.Sort(sids)
	return sids, nil
}

func (m *memoryFin) add(sid int32, pub, end int64, value float64) {
	m.rows[ormFin.FinIncome] = append(m.rows[ormFin.FinIncome], &ormFin.FinRow{Sid: sid, PubMS: pub, PeriodEnd: end, Period: ormFin.FinPeriodQuarter, Currency: "CNY", Items: map[string]float64{"net_income": value}})
}

func finPlan(t testing.TB) *fcore.Plan {
	t.Helper()
	plan, err := fcore.New().
		Add("quality", fcore.ZScore(fcore.Fin(ormFin.FinIncome, "", "net_income", "1h", 0))).
		Add("price", fcore.Field("kline", "close", "1h")).
		Compile()
	if err != nil {
		t.Fatal(err)
	}
	return plan
}

// finArchiveConfig is the archive replay with a fundamentals score: every instrument has an old report and
// publishes a new one somewhere inside the replayed day.
func finArchiveConfig(t *testing.T) (Config, *memoryFin) {
	c := ArchiveConfig(t, false)
	c.Plan = finPlan(t)
	c.Combo = research.ComboSpec{Method: research.Fixed, Columns: []string{"quality"}, Weights: map[string]float64{"quality": 1}}
	db := &memoryFin{rows: map[string][]*ormFin.FinRow{}}
	q1, q2 := time.Date(1969, 6, 30, 0, 0, 0, 0, time.UTC).UnixMilli(), time.Date(1969, 9, 30, 0, 0, 0, 0, time.UTC).UnixMilli()
	for sid := int32(1); sid <= 24; sid++ {
		db.add(sid, -1000*sideHour+int64(sid), q1, float64(sid))
		db.add(sid, int64(3+sid%20)*sideHour+sideHour/2, q2, float64((sid*7)%24)-10)
	}
	return c, db
}

func TestReplayReadsFundamentalsPointInTime(t *testing.T) {
	c, db := finArchiveConfig(t)
	if _, err := Run(context.Background(), c, nil, &Capture{Targets: map[int64]map[int32]float64{}}); err == nil {
		t.Fatal("a plan reading fundamentals must not run without a source or a loader")
	}
	c.FinLoader = NewOrmFin(db)
	loaded := &Capture{Targets: map[int64]map[int32]float64{}}
	result, err := Run(context.Background(), c, nil, loaded)
	if err != nil {
		t.Fatal(err)
	}
	if len(db.loads) != 1 || db.loads[0].Statement != ormFin.FinIncome || len(db.loads[0].Sids) != 24 || db.loads[0].FromMS != sideHour || db.loads[0].ToMS != 28*sideHour+2 || !reflect.DeepEqual(db.loads[0].Fields, []string{"net_income"}) {
		t.Fatalf("the replay loads each view once for its window: %+v", db.loads)
	}
	if result.Decisions != 28 || len(loaded.Targets) == 0 {
		t.Fatalf("decisions %d targets %d", result.Decisions, len(loaded.Targets))
	}
	distinct := map[string]bool{}
	for _, targets := range loaded.Targets {
		distinct[reflect.ValueOf(targets).String()+sprintTargets(targets)] = true
	}
	if len(distinct) < 5 {
		t.Fatalf("publications inside the day must move the book: %d distinct target sets", len(distinct))
	}

	// A fixed set built by the caller gives the same run.
	set, err := finputs.LoadFinSet(context.Background(), NewOrmFin(db), c.Plan.FinInputs(), universeSIDs(c.Snapshot.Universe), finputs.FinWindow{})
	if err != nil {
		t.Fatal(err)
	}
	fixed := c
	fixed.FinLoader, fixed.Fin = nil, set
	preset := &Capture{Targets: map[int64]map[int32]float64{}}
	other, err := Run(context.Background(), fixed, nil, preset)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(loaded.Targets, preset.Targets) || other.StrategyHash != result.StrategyHash {
		t.Fatal("a preset source and the loader must give the same replay")
	}

	// The expression form is the same strategy.
	dsl := c
	dsl.Plan, dsl.Combo = nil, research.ComboSpec{}
	dsl.Expressions = &expr.Spec{SchemaVersion: 1, TimeFrame: "1h", Bindings: map[string]expr.Binding{"kline": {Source: "kline", TimeFrame: "1h"}},
		Outputs: map[string]string{"quality": "cs.zscore(fin_income.net_income)", "price": "kline.close"},
		Combine: research.ComboSpec{Method: research.Fixed, Weights: map[string]float64{"quality": 1, "price": 0}}}
	fromText := &Capture{Targets: map[int64]map[int32]float64{}}
	if _, err = Run(context.Background(), dsl, nil, fromText); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(loaded.Targets, fromText.Targets) {
		t.Fatal("expression replay differs from the Go plan")
	}

	// Reports and restatements published after 20h never change a decision made at or before 20h.
	cut := 20 * sideHour
	for sid := int32(1); sid <= 24; sid++ {
		db.add(sid, cut+int64(sid)*60_000, time.Date(1969, 9, 30, 0, 0, 0, 0, time.UTC).UnixMilli(), float64(100-sid*9))
	}
	db.loads = nil
	later := &Capture{Targets: map[int64]map[int32]float64{}}
	if _, err = Run(context.Background(), c, nil, later); err != nil {
		t.Fatal(err)
	}
	changed := false
	for at, targets := range loaded.Targets {
		same := reflect.DeepEqual(targets, later.Targets[at])
		if at <= cut+sideHour/2 && !same {
			t.Fatalf("decision at %d changed by rows published after %d", at, cut)
		}
		changed = changed || !same
	}
	if !changed {
		t.Fatal("the later publications must change later decisions")
	}

	db.fail = true
	if _, err = Run(context.Background(), c, nil, &Capture{Targets: map[int64]map[int32]float64{}}); err == nil {
		t.Fatal("a loader failure must fail the run")
	}
	feed := NewOrmFin(db)
	if _, err := feed.FinFingerprint(context.Background(), ormFin.FinIncome, 0, 0); err == nil {
		t.Fatal("fingerprint failure must surface")
	}
	if _, err := feed.FinPublishedBetween(context.Background(), ormFin.FinIncome, 0, 0); err == nil {
		t.Fatal("publication query failure must surface")
	}
	var typed *errs.Error
	if _, err := feed.LoadFin(context.Background(), ormFin.FinLoadOptions{Statement: ormFin.FinIncome}); !errors.As(err, &typed) {
		t.Fatalf("loader error keeps its type: %v", err)
	}
}

func sprintTargets(targets map[int32]float64) string {
	sids := make([]int32, 0, len(targets))
	for sid := range targets {
		sids = append(sids, sid)
	}
	slices.Sort(sids)
	out := ""
	for _, sid := range sids {
		out += string(rune('a'+sid)) + map[bool]string{true: "+", false: "-"}[targets[sid] > 0]
	}
	return out
}

func TestReplayMembershipUniverse(t *testing.T) {
	c := ArchiveConfig(t, false)
	index := refdata.IndexGroup("TESTIDX")
	halted := refdata.FlagGroup("halted")
	// The book is first built at 25h. One constituent joins at 26h, one leaves at 27h, one is flagged from 27h.
	rows := []*refdata.Membership{{Group: halted, Sid: 4, StartMS: 27 * sideHour}, {Group: index, Sid: 20, StartMS: 26 * sideHour}}
	for sid := int32(1); sid <= 12; sid++ {
		row := &refdata.Membership{Group: index, Sid: sid}
		if sid == 8 {
			row.EndMS = 27 * sideHour
		}
		rows = append(rows, row)
	}
	c.Snapshot.Universe.Static = false
	c.RollingUniverse = &finputs.RollingUniverseConfig{Group: index, ExcludeGroups: []string{halted}}
	if _, err := Run(context.Background(), c, nil, &Capture{Targets: map[int64]map[int32]float64{}}); err == nil {
		t.Fatal("a membership universe needs a membership input")
	}
	members := refdata.NewMembershipIndex(rows)
	c.Membership = members
	out := &Capture{Targets: map[int64]map[int32]float64{}}
	result, err := Run(context.Background(), c, nil, out)
	if err != nil {
		t.Fatal(err)
	}
	if result.UniverseNominal != 24 || len(out.Targets) != 4 {
		t.Fatalf("nominal %d, %d target sets", result.UniverseNominal, len(out.Targets))
	}
	for at, targets := range out.Targets {
		for sid := range targets {
			if !members.Contains(index, sid, at) || members.Contains(halted, sid, at) {
				t.Fatalf("decision at %dh holds sid %d outside the point-in-time universe", at/sideHour, sid)
			}
		}
	}
	held := func(hour int64, sid int32) bool { _, ok := out.Targets[hour*sideHour][sid]; return ok }
	if held(25, 20) || !held(26, 20) {
		t.Fatalf("the joiner enters at its start: %v", out.Targets)
	}
	if !held(25, 8) || !held(26, 8) || held(27, 8) || held(28, 8) {
		t.Fatalf("the leaver is dropped at its end: %v", out.Targets)
	}
	if !held(26, 4) || held(27, 4) {
		t.Fatalf("a flagged constituent is excluded while flagged: %v", out.Targets)
	}
}

func TestLiveRefreshFundamentalsSwapsAtomically(t *testing.T) {
	c := ArchiveConfig(t, false)
	c.Manifest.Costs.FundingPolicy = "explicit-zero"
	c.Manifest.Portfolio.K = 1
	sids := []int32{1, 2, 3, 4}
	c.Snapshot.Universe = fcore.Universe{Version: "live-fin", Static: true, Investable: sids, Tradable: sids, Reference: sids, Evaluation: sids}
	c.Prices = PriceStream{Source: "kline", TimeFrame: "1h", Field: "close"}
	c.Plan = finPlan(t)
	c.Combo = research.ComboSpec{Method: research.Fixed, Columns: []string{"quality"}, Weights: map[string]float64{"quality": 1}}
	db := &memoryFin{rows: map[string][]*ormFin.FinRow{}}
	q1, q2 := time.Date(1969, 6, 30, 0, 0, 0, 0, time.UTC).UnixMilli(), time.Date(1969, 9, 30, 0, 0, 0, 0, time.UTC).UnixMilli()
	for _, sid := range sids {
		db.add(sid, -1000*sideHour, q1, float64(10*sid))
	}
	c.FinLoader = NewOrmFin(db)
	now := sideHour + 2
	out := &Capture{Targets: map[int64]map[int32]float64{}}
	live, err := NewLive(context.Background(), c, &scopedQuoteSink{}, func() int64 { return now }, out)
	if err != nil {
		t.Fatal(err)
	}
	defer live.Stop()
	if len(db.loads) != 1 || len(db.loads[0].Sids) != 4 || db.loads[0].ToMS != 0 {
		t.Fatalf("live loads the timelines once at start, open ended: %+v", db.loads)
	}
	decide := func(bar int64) map[int32]float64 {
		t.Helper()
		now = bar*sideHour + 2
		for _, sid := range sids {
			row := fcore.Record(orm.DataSeries{Source: "kline", TimeFrame: "1h", Sid: sid, Closed: true, EndMS: bar * sideHour, Values: map[string]any{"close": 100 + float64(sid)}}, 1, bar*sideHour+1, now, "v1")
			if err := live.Observe(context.Background(), row); err != nil {
				t.Fatal(err)
			}
		}
		if err := live.Flush(context.Background(), bar*sideHour); err != nil {
			t.Fatal(err)
		}
		var latest int64
		for at := range out.Targets {
			latest = max(latest, at)
		}
		if latest < bar*sideHour {
			t.Fatalf("no decision for bar %d", bar)
		}
		return out.Targets[latest]
	}
	first := decide(1)
	if first[4] <= 0 || first[1] >= 0 {
		t.Fatalf("long the best, short the worst report: %v", first)
	}
	// A report is stored but the store is not refreshed: decisions keep reading the loaded set.
	db.add(1, sideHour+sideHour/2, q2, 500)
	if second := decide(2); !reflect.DeepEqual(second, first) || len(db.loads) != 1 {
		t.Fatalf("without a refresh nothing changes and nothing is loaded: %v", second)
	}
	if err = live.RefreshFundamentals(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(db.loads) != 2 {
		t.Fatalf("a refresh reloads each view once: %d", len(db.loads))
	}
	third := decide(3)
	if third[1] <= 0 || third[2] >= 0 {
		t.Fatalf("after the refresh the new report leads: %v", third)
	}
	// A failed reload keeps the set in use.
	db.fail = true
	if err = live.RefreshFundamentals(context.Background()); err == nil {
		t.Fatal("a failed reload must be reported")
	}
	db.fail = false
	if fourth := decide(4); !reflect.DeepEqual(fourth, third) {
		t.Fatalf("a failed reload must not disturb decisions: %v", fourth)
	}
}

// The TestRealDB* tests run the production fundamentals access of the factor engine (OrmFin over *ormStorage.Queries)
// against real servers through the production schema path:
//
//	BANBOT_TEST_INTEGRATION=1 BANBOT_TEST_QDB_URL=... BANBOT_TEST_PG_URL=... go test -count=1 -run TestRealDB ./factor/runner/
//
// They write under sids unique to the run and never drop or truncate.
func TestRealDBQuestFactorFundamentals(t *testing.T) {
	realDBFactorFundamentals(t, "BANBOT_TEST_QDB_URL", "questdb")
}

func TestRealDBTimescaleFactorFundamentals(t *testing.T) {
	realDBFactorFundamentals(t, "BANBOT_TEST_PG_URL", "timescale")
}

func realDBFactorFundamentals(t *testing.T, env, dbType string) {
	testutil.RequireIntegration(t)
	url := os.Getenv(env)
	if url == "" {
		t.Skipf("set %s to run this test against a real %s", env, dbType)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	dataDir := filepath.Join(os.TempDir(), "banbot-realdb")
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if resolved, err := filepath.EvalSymlinks(dataDir); err == nil {
		dataDir = resolved
	}
	dbCfg := &config.DatabaseConfig{Url: url, DbType: dbType, AutoCreate: true, Migrate: true, MaxPoolSize: 10}
	storage, openErr := ormStorage.OpenStorage(ctx, dbCfg, dataDir)
	if openErr != nil {
		t.Fatalf("open %s: %v", dbType, openErr)
	}
	t.Cleanup(storage.Close)
	if err := storage.EnsureSchema(ctx, dbCfg, schemas.RefSteps()); err != nil {
		t.Fatalf("ensure %s schema: %v", dbType, err)
	}
	q, conn, connErr := storage.Conn(ctx)
	if connErr != nil {
		t.Fatal(connErr)
	}
	defer conn.Release()

	const day = int64(86_400_000)
	now := time.Now()
	base := int32(1_300_000_000 + now.UnixNano()/1000%700_000_000)
	sids := []int32{base + 1, base + 2, base + 3}
	day0 := time.Date(2022, 12, 1, 0, 0, 0, 0, time.UTC).UnixMilli()
	at := func(d int) int64 { return day0 + int64(d)*day }
	written := map[string]map[int32][]*ormFin.FinRow{ormFin.FinIncome: {}, ormFin.FinValuation: {}}
	save := func(statement string, sid int32, rows ...*ormFin.FinRow) {
		t.Helper()
		for _, row := range rows {
			row.Sid = sid
		}
		if _, err := ormFin.On(q).SaveFinReports(ctx, statement, sid, rows, time.Now().UnixMilli()); err != nil {
			t.Fatal(err)
		}
		written[statement][sid] = append(written[statement][sid], rows...)
	}
	ttm := func(pubDay, endDay int, profit float64) *ormFin.FinRow {
		return &ormFin.FinRow{PubMS: at(pubDay) + 9*sideHour, PeriodEnd: at(endDay), Period: ormFin.FinPeriodTTM, Currency: "CNY", Items: map[string]float64{"net_income": profit}}
	}
	cap := func(d int, value float64) *ormFin.FinRow {
		return &ormFin.FinRow{PubMS: at(d) + 8*sideHour, PeriodEnd: at(d), Period: ormFin.FinPeriodDaily, Currency: "CNY", Items: map[string]float64{"market_cap": value}}
	}
	save(ormFin.FinIncome, sids[0], ttm(-300, -365, 100), ttm(20, 0, 130), ttm(60, 31, 160))
	save(ormFin.FinIncome, sids[1], ttm(-290, -365, 50), ttm(45, 0, 40))
	for d := 0; d < 70; d += 7 {
		save(ormFin.FinValuation, sids[0], cap(d, 1000+float64(d)))
		save(ormFin.FinValuation, sids[1], cap(d+1, 500))
	}
	fin := NewOrmFin(ormFin.On(q))
	// Wait until everything written is readable (QuestDB applies the WAL asynchronously).
	waitVisible := func() {
		t.Helper()
		deadline := time.Now().Add(60 * time.Second)
		for {
			ok := true
			for statement, period := range map[string]string{ormFin.FinIncome: ormFin.FinPeriodTTM, ormFin.FinValuation: ""} {
				timelines, err := fin.LoadFin(ctx, ormFin.FinLoadOptions{Statement: statement, Period: period, Sids: sids, FromMS: at(-400), LookbackMS: 500 * day})
				if err != nil {
					t.Fatal(err)
				}
				for sid, rows := range written[statement] {
					if timelines[sid] == nil || timelines[sid].Len() != len(rows) {
						ok = false
					}
				}
			}
			if ok {
				return
			}
			if time.Now().After(deadline) {
				t.Fatal("written fundamentals did not become visible")
			}
			time.Sleep(200 * time.Millisecond)
		}
	}
	waitVisible()

	// brute is the latest-period as-of over the rows this test wrote.
	brute := func(statement, field string, sid int32, tMS int64, growth bool) float64 {
		latest := map[int64]*ormFin.FinRow{}
		var ends []int64
		for _, row := range written[statement][sid] {
			if row.PubMS > tMS {
				continue
			}
			if old := latest[row.PeriodEnd]; old == nil {
				ends = append(ends, row.PeriodEnd)
				latest[row.PeriodEnd] = row
			} else if row.PubMS > old.PubMS {
				latest[row.PeriodEnd] = row
			}
		}
		if len(ends) == 0 {
			return math.NaN()
		}
		slices.Sort(ends)
		cur := latest[ends[len(ends)-1]].Items[field]
		if !growth {
			return cur
		}
		if len(ends) < 2 {
			return math.NaN()
		}
		prev := latest[ends[len(ends)-2]].Items[field]
		return (cur - prev) / math.Abs(prev)
	}
	same := func(a, b float64) bool { return a == b || (math.IsNaN(a) && math.IsNaN(b)) || math.Abs(a-b) < 1e-9 }

	// ---- panels through the production loader and change feed ----
	grid, err := fpanel.NewPanelGrid("", nil, at(0), at(90)) // spans the turn of the year: two chunks
	if err != nil {
		t.Fatal(err)
	}
	feed := &recordingFinFeed{OrmFin: fin, seen: map[string]map[ormFin.FinFingerprint]bool{}}
	store, err := fpanel.NewPanelStore(fin, feed, 16<<20, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	specs := map[string]fpanel.FinPanelSpec{
		"income": {Statement: ormFin.FinIncome, Period: ormFin.FinPeriodTTM, Field: "net_income"},
		"growth": {Statement: ormFin.FinIncome, Period: ormFin.FinPeriodTTM, Field: "net_income@growth"},
		"cap":    {Statement: ormFin.FinValuation, Field: "market_cap"},
	}
	checkPanels := func(where string) map[string]fpanel.PanelBuildStats {
		t.Helper()
		all := map[string]fpanel.PanelBuildStats{}
		for name, spec := range specs {
			panel, stats, err := store.FinPanel(ctx, spec, grid, sids)
			if err != nil {
				t.Fatalf("%s %s: %v", where, name, err)
			}
			if stats.Chunks != 2 || stats.Hits+stats.Refreshed+stats.Rebuilt != 2 {
				t.Fatalf("%s %s: %+v", where, name, stats)
			}
			all[name] = stats
			field := "net_income"
			if spec.Statement == ormFin.FinValuation {
				field = "market_cap"
			}
			for r, gridMS := range grid.Times {
				for s, sid := range sids {
					if want, got := brute(spec.Statement, field, sid, gridMS, name == "growth"), panel.At(r, s); !same(want, got) {
						t.Fatalf("%s %s: sid %d date %d: panel %v, expected %v", where, name, sid-base, grid.Dates[r], got, want)
					}
				}
			}
		}
		return all
	}
	// The cache is valid exactly when the change feed returns the same window fingerprints. Other writers share
	// the server (and may delete their rows), so a full hit is asserted only when the feed's answers of the two
	// builds are identical: that is the cache's own input, sampled where it is read, not a proxy sampled elsewhere.
	feed.reset()
	first := checkPanels("first build")
	firstSeen := feed.take()
	if first["income"].Rebuilt != 2 || first["income"].LoaderCalls != 1 {
		t.Fatalf("first build: %+v", first["income"])
	}
	second := checkPanels("second call")
	if feed.stableSince(firstSeen) {
		for name, stats := range second {
			if stats.Hits != 2 || stats.LoaderCalls != 0 {
				t.Fatalf("second call of %s must be served from the cache: %+v", name, stats)
			}
		}
	}
	published, err := fin.FinPublishedBetween(ctx, ormFin.FinIncome, at(40), at(50))
	if err != nil || !slices.Contains(published, sids[1]) || slices.Contains(published, sids[0]) {
		t.Fatalf("publications in the window: %v %v", published, err)
	}

	// A new report inside the second chunk's year and a restatement of an old period.
	save(ormFin.FinIncome, sids[2], ttm(40, 0, 77))
	save(ormFin.FinIncome, sids[1], ttm(70, 0, 45))
	waitVisible()
	third := checkPanels("after new reports")
	if third["income"].Refreshed+third["income"].Rebuilt < 1 || third["income"].LoaderCalls < 1 {
		t.Fatalf("new publications must invalidate the chunk they fall in: %+v", third["income"])
	}

	// ---- leaves through LoadFinSet ----
	plan, err := fcore.New().
		Add("price", fcore.Field("kline", "close", "1d")).
		Add("ey", fcore.Div(fcore.Fin(ormFin.FinIncome, ormFin.FinPeriodTTM, "net_income", "1d", 0), fcore.Fin(ormFin.FinValuation, "", "market_cap", "1d", 30*day))).
		Compile()
	if err != nil {
		t.Fatal(err)
	}
	set, err := finputs.LoadFinSet(ctx, fin, plan.FinInputs(), sids, finputs.FinWindow{FromMS: grid.Times[0], ToMS: grid.Times[grid.Len()-1]})
	if err != nil {
		t.Fatal(err)
	}
	session, err := fcore.NewSession(plan)
	if err != nil {
		t.Fatal(err)
	}
	session.SetSideInputs(fcore.SideInputs{Fin: set})
	symbols := map[int32]string{sids[0]: "A", sids[1]: "B", sids[2]: "C"}
	valid := 0
	for _, gridMS := range grid.Times {
		var rows []fstore.VersionRecord
		var need []fcore.Requirement
		for _, sid := range sids {
			rows = append(rows, fcore.Record(orm.DataSeries{Source: "kline", Sid: sid, TimeMS: gridMS - day, EndMS: gridMS, Closed: true, TimeFrame: "1d", Values: map[string]any{"close": 1.0}}, 1, gridMS, gridMS, "v1"))
			need = append(need, fcore.Requirement{SID: sid, Source: "kline", TimeFrame: "1d", EventTime: gridMS})
		}
		snapshot, err := fcore.Freeze(fcore.SnapshotSpec{DecisionTime: gridMS, ReplayTime: gridMS, Universe: fcore.Universe{Version: "u", Investable: sids, Reference: sids, Tradable: sids, Evaluation: sids, Static: true}, SIDMap: symbols, Schemas: map[string]string{"kline": "s1"}, SourceVersions: map[string]string{"kline": "v1"}, VisibilityPolicy: "published-and-received"}, rows, need)
		if err != nil {
			t.Fatal(err)
		}
		frame, err := session.Evaluate(snapshot)
		if err != nil {
			t.Fatal(err)
		}
		for _, sid := range sids {
			want := brute(ormFin.FinIncome, "net_income", sid, gridMS, false) / brute(ormFin.FinValuation, "market_cap", sid, gridMS, false)
			if len(written[ormFin.FinValuation][sid]) > 0 && gridMS-(at(63)+8*sideHour) > 30*day {
				want = math.NaN() // past the staleness limit of the valuation leaf
			}
			got := frame.Values["ey"][sid]
			if (got.Validity == fcore.Valid) != !math.IsNaN(want) || (got.Validity == fcore.Valid && !same(got.Value, want)) {
				t.Fatalf("sid %d at %d: leaf %v, expected %v", sid-base, gridMS, got, want)
			}
			if got.Validity == fcore.Valid {
				valid++
			}
		}
	}
	if valid < 100 {
		t.Fatalf("only %d valid earnings-yield cells", valid)
	}
}

// recordingFinFeed is the production change feed that remembers every fingerprint it answered per window.
type recordingFinFeed struct {
	*OrmFin
	mu   sync.Mutex
	seen map[string]map[ormFin.FinFingerprint]bool
}

func (f *recordingFinFeed) FinFingerprint(ctx context.Context, statement string, fromMS, toMS int64) (ormFin.FinFingerprint, error) {
	fp, err := f.OrmFin.FinFingerprint(ctx, statement, fromMS, toMS)
	if err == nil {
		key := fmt.Sprintf("%s|%d|%d", statement, fromMS, toMS)
		f.mu.Lock()
		if f.seen[key] == nil {
			f.seen[key] = map[ormFin.FinFingerprint]bool{}
		}
		f.seen[key][fp] = true
		f.mu.Unlock()
	}
	return fp, err
}

func (f *recordingFinFeed) reset() {
	f.mu.Lock()
	f.seen = map[string]map[ormFin.FinFingerprint]bool{}
	f.mu.Unlock()
}

// take returns the answers recorded since the last reset and starts a new recording.
func (f *recordingFinFeed) take() map[string]map[ormFin.FinFingerprint]bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := f.seen
	f.seen = map[string]map[ormFin.FinFingerprint]bool{}
	return out
}

// stableSince reports whether every window answered one fingerprint in both recordings and the same one.
func (f *recordingFinFeed) stableSince(first map[string]map[ormFin.FinFingerprint]bool) bool {
	second := f.take()
	if len(first) != len(second) {
		return false
	}
	for key, a := range first {
		b := second[key]
		if len(a) != 1 || len(b) != 1 {
			return false
		}
		for fp := range a {
			if !b[fp] {
				return false
			}
		}
	}
	return true
}
