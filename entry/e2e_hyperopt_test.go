package entry

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/banbox/banbot/orm/schemas"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/orm/catalog"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"

	// End-to-end hyper optimization on a real database: the golden crypto workload (six symbols, 4000 15m bars) with
	// a parameterised version of its ma_cross strategy, optimized through the production CLI entry (runExplicitOptimization
	// -> opt.RunOptimize). Checks:
	//
	//   - one trial equals a normal back-test of the same parameters;
	//   - trials evaluated in parallel give the same per-trial results as trials evaluated one by one;
	//   - throughput (trials/s, allocations) of N trials, BANBOT_E2E_HYPEROPT_TRIALS=N (reported, not asserted).
	//
	// Uses the harness of e2e_realdb_harness_test.go (BANBOT_TEST_INTEGRATION=1 and a database URL).

	ta "github.com/banbox/banta"
)

const hoStrategy = "ho:ma_cross"

var hoRegisterOnce sync.Once

// hoRegisterStrategy registers the golden ma_cross with its two periods as hyper parameters.
func hoRegisterStrategy() {
	hoRegisterOnce.Do(func() {
		strat.RegisterStrategy(hoStrategy, func(pol *config.RunPolicyConfig) *strat.TradeStrat {
			fastN := pol.DefInt("fast", 7, core.PUniform(3, 12))
			slowN := pol.DefInt("slow", 25, core.PUniform(15, 40))
			return &strat.TradeStrat{
				Spec: strat.Spec{
					WarmupNum:     glWarmBars,
					RunTimeFrames: []string{glTF},
				},
				Handlers: strat.Handlers{
					OnBar: func(s *strat.StratJob) {
						e := s.Env
						fast, slow := ta.SMA(e.Close, fastN), ta.SMA(e.Close, slowN)
						c := e.Close.Get(0)
						up := fast.Get(0) > slow.Get(0) && fast.Get(1) <= slow.Get(1)
						down := fast.Get(0) < slow.Get(0) && fast.Get(1) >= slow.Get(1)
						if up {
							_ = s.Orders().Close(&strat.ExitReq{Tag: "cross_dn", Dirt: core.OdDirtShort})
							_ = s.Orders().Open(&strat.EnterReq{Tag: "cross_up", StopLossVal: c * 0.02, TakeProfitVal: c * 0.035})
						} else if down {
							_ = s.Orders().Close(&strat.ExitReq{Tag: "cross_up", Dirt: core.OdDirtLong})
							_ = s.Orders().Open(&strat.EnterReq{Tag: "cross_dn", Short: true, StopLossVal: c * 0.02, TakeProfitVal: c * 0.035})
						}
					},
				},
			}
		})
	})
}

// hoFixture is the seeded database and the config text of the workload.
type hoFixture struct {
	dir     string
	cfgText string
	backend e2eBackend
	// render is the config text with the given run_policy entries (yaml list items)
	render func(policies string) string
}

// hoSeed seeds the golden linear workload on the first configured backend.
func hoSeed(t *testing.T) *hoFixture {
	t.Helper()
	hoRegisterStrategy()
	b := e2eBackends(t)[0]
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	t.Cleanup(cancel)
	dir := e2eDataDir(t)
	dbCfg := &config.DatabaseConfig{Url: b.URL, DbType: b.DBType, AutoCreate: true, MaxPoolSize: 30}
	storage, err := ormStorage.OpenStorage(ctx, dbCfg, dir)
	if err != nil {
		t.Fatalf("open %s: %v", b.Name, err)
	}
	t.Cleanup(storage.Close)
	if err := storage.EnsureSchema(ctx, dbCfg, schemas.RefSteps()); err != nil {
		t.Fatalf("ensure schema: %v", err)
	}
	tag := "E2" + strings.ToUpper(strconv.FormatInt(time.Now().UnixNano()/1000, 36))
	env := &e2eEnv{T: t, Backend: b, Tag: tag, DataDir: dir, Ctx: ctx, Storage: storage, DB: dbCfg,
		Catalog:   catalog.NewCatalogWithStorage(storage, catalog.NewSIDAllocatorForStorage(storage.Identity(), dir), ""),
		venues:    map[string]*e2eVenue{},
		snapshots: map[string]map[string]any{}}
	if err := catalog.BindExSymbolRecoveryDir(env.Catalog, dir); err != nil {
		t.Fatal(err)
	}
	variant := glVariants[1] // linear
	old := glSyms
	glSyms = variant.syms
	defer func() { glSyms = old }()
	perSym := make([][]e2eBar, len(glSyms))
	for _, bar := range glGenBars() {
		perSym[bar.sym] = append(perSym[bar.sym], e2eBar{MS: bar.ms, O: bar.o, H: bar.h, L: bar.l, C: bar.c, V: 100_000})
	}
	markets := make([]*banexg.Market, len(glSyms))
	for i, s := range glSyms {
		markets[i] = glMarketOf(s, variant.market)
	}
	venue := env.Venue("binance", variant.market, markets...)
	inss := env.Seed(venue)
	for i, s := range glSyms {
		env.InsertBars(inss[s], glTF, perSym[i])
	}
	cfg := fmt.Sprintf(`
markets:
  crypto: {venue: binance, type: %s, quote: [USDT]}
base_currency: USDT
stake_amount: 200
leverage: %v
open_vol_rate: 1
bt_net_cost: 15
bt_slippage_bps: 2
bt_funding_apr: 10
bt_gap_bars: 20
bt_gap_min_hours: 48
bt_delist_penalty_bps: 30
max_open_orders: 60
max_simul_open: 60
wallet_amounts: {USDT: 20000}
accounts: {default: {leverage: %v, max_open_orders: 60}}
run_timeframes: [%s]
pairs: [%s]
run_policy:
%%s
`, variant.market, variant.lever, variant.lever, glTF, strings.Join(glSyms, ", "))
	render := func(policies string) string {
		setup := &e2eSetup{Config: fmt.Sprintf(cfg, policies), TimeStart: "2024-01-01T00:00:00Z", TimeEnd: "2024-02-11T16:40:00Z"}
		return env.configText(setup)
	}
	return &hoFixture{dir: dir, cfgText: render("  - name: " + hoStrategy), backend: b, render: render}
}

// hoArgs are the command arguments of one optimize run.
func (f *hoFixture) args(out, sampler string, rounds, parallel int) *config.CmdArgs {
	args := &config.CmdArgs{NoDefault: true, DataDir: f.dir, ConfigData: f.cfgText, OutPath: out, NetDisable: true,
		OptRounds: rounds, Sampler: sampler, Picker: "score", SamplerSeed: 3}
	hoSetParallel(args, parallel)
	return args
}

// hoSetParallel sets the in-process trial parallelism when the version under test has the field.
func hoSetParallel(args *config.CmdArgs, parallel int) {
	if field := reflect.ValueOf(args).Elem().FieldByName("Parallel"); field.IsValid() {
		field.SetInt(int64(parallel))
	}
}

func (f *hoFixture) optimize(t testing.TB, out, sampler string, rounds, parallel int) []opt.WorkbenchTrial {
	t.Helper()
	if err := runExplicitOptimization(f.args(out, sampler, rounds, parallel), opt.RunOptimize); err != nil {
		t.Fatalf("optimize: %v", err)
	}
	rows, err := hoReadTrials(out + opt.TrialFileSuffix)
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

func hoReadTrials(path string) ([]opt.WorkbenchTrial, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var rows []opt.WorkbenchTrial
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		var row opt.WorkbenchTrial
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			return nil, err
		}
		rows = append(rows, row)
	}
	return rows, nil
}

// hoByParams keys the trial rows by their parameters.
func hoByParams(rows []opt.WorkbenchTrial) map[string]opt.WorkbenchTrial {
	out := make(map[string]opt.WorkbenchTrial, len(rows))
	for _, row := range rows {
		out[fmt.Sprintf("fast=%v,slow=%v", row.Params["fast"], row.Params["slow"])] = row
	}
	return out
}

func sameTrialResult(a, b opt.WorkbenchTrial) bool {
	if a.Status != b.Status || (a.Score == nil) != (b.Score == nil) || (a.Metrics == nil) != (b.Metrics == nil) {
		return false
	}
	if a.Score != nil && *a.Score != *b.Score {
		return false
	}
	if a.Metrics != nil && (a.Metrics.Orders != b.Metrics.Orders || !sameFloatPtr(a.Metrics.Return, b.Metrics.Return) ||
		!sameFloatPtr(a.Metrics.Drawdown, b.Metrics.Drawdown) || !sameFloatPtr(a.Metrics.Sharpe, b.Metrics.Sharpe)) {
		return false
	}
	return true
}

func sameFloatPtr(a, b *float64) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b || math.IsNaN(*a) && math.IsNaN(*b)
}

// One trial of the optimizer equals a normal back-test of the same parameters.
func TestE2EHyperoptSingleTrialMatchesBacktest(t *testing.T) {
	f := hoSeed(t)
	rows := f.optimize(t, filepath.Join(t.TempDir(), "opt.log"), "random", 1, 1)
	if len(rows) != 1 || rows[0].Status == "failed" {
		t.Fatalf("trial rows = %+v", rows)
	}
	trial := rows[0]
	// the same parameters as a plain back-test
	cfg := f.render(fmt.Sprintf("  - name: %s\n    params: {fast: %v, slow: %v}", hoStrategy, trial.Params["fast"], trial.Params["slow"]))
	out := t.TempDir()
	args := &config.CmdArgs{NoDefault: true, DataDir: f.dir, ConfigData: cfg, OutPath: out, NetDisable: true}
	if err := runExplicitBackTest(args); err != nil {
		t.Fatalf("backtest: %v", err)
	}
	res := e2eLoadResult(t, f.backend.Name, "", out)
	if trial.Metrics == nil || trial.Metrics.Orders != len(res.Orders) {
		t.Fatalf("trial orders = %+v, back-test orders = %d", trial.Metrics, len(res.Orders))
	}
	for key, got := range map[string]*float64{"totProfitPct": trial.Metrics.Return, "showDrawDownPct": trial.Metrics.Drawdown} {
		if got == nil || math.Abs(*got-res.Num(key)) > 1e-9 {
			t.Fatalf("%s: trial %v, back-test %v", key, got, res.Num(key))
		}
	}
	t.Logf("params %v: %d orders, return %.4f%%, identical to the back-test", trial.Params, len(res.Orders), res.Num("totProfitPct"))
}

// Trials evaluated in parallel give the same per-trial results as trials evaluated one by one (the random sampler
// proposes the same parameters whatever the batch size).
func TestE2EHyperoptParallelMatchesSequential(t *testing.T) {
	f := hoSeed(t)
	const rounds = 12
	seq := f.optimize(t, filepath.Join(t.TempDir(), "seq.log"), "random", rounds, 1)
	par := f.optimize(t, filepath.Join(t.TempDir(), "par.log"), "random", rounds, 4)
	if len(seq) != rounds || len(par) != rounds {
		t.Fatalf("rows: sequential %d, parallel %d, want %d", len(seq), len(par), rounds)
	}
	seqBy, parBy := hoByParams(seq), hoByParams(par)
	for i := range seq {
		t.Logf("trial %d: seq %v %s | par %v %s", i, seq[i].Params, seq[i].Status, par[i].Params, par[i].Status)
	}
	traded := 0
	for key, want := range seqBy {
		got, ok := parBy[key]
		if !ok || !sameTrialResult(want, got) {
			t.Fatalf("trial %s differs (found=%v):\n sequential score=%v metrics=%+v\n parallel   score=%v metrics=%+v", key, ok,
				ptrVal(want.Score), want.Metrics, ptrVal(got.Score), got.Metrics)
		}
		if want.Metrics != nil && want.Metrics.Orders > 0 {
			traded++
		}
	}
	if traded < rounds/2 {
		t.Fatalf("only %d of %d trials traded: the fixture no longer exercises the engine", traded, rounds)
	}
	t.Logf("%d trials, %d distinct parameter sets, identical per-trial results", rounds, len(seqBy))
}

// Throughput of an optimize run: BANBOT_E2E_HYPEROPT_TRIALS=N runs N trials per iteration at the parallelism of
// BANBOT_E2E_HYPEROPT_PARALLEL (default 1) and logs trials/s, allocations and the peak heap. The harness seeds the
// data with the *testing.T of this test, so it is a test that drives testing.Benchmark.
func TestE2EHyperoptThroughput(t *testing.T) {
	trials, _ := strconv.Atoi(os.Getenv("BANBOT_E2E_HYPEROPT_TRIALS"))
	if trials <= 0 {
		t.Skip("set BANBOT_E2E_HYPEROPT_TRIALS=N to measure hyper optimization throughput")
	}
	parallel, _ := strconv.Atoi(os.Getenv("BANBOT_E2E_HYPEROPT_PARALLEL"))
	f := hoSeed(t)
	var peak uint64
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		var m runtime.MemStats
		for {
			select {
			case <-stop:
				return
			case <-time.After(20 * time.Millisecond):
				runtime.ReadMemStats(&m)
				if m.HeapAlloc > peak {
					peak = m.HeapAlloc
				}
			}
		}
	}()
	result := testing.Benchmark(func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			f.optimize(b, filepath.Join(b.TempDir(), "opt.log"), "random", trials, parallel)
		}
	})
	close(stop)
	<-done
	perRun := time.Duration(result.NsPerOp())
	t.Logf("BenchmarkE2EHyperopt trials=%d parallel=%d: %v per run, %.2f trials/s, %s, peak heap %.0f MB, runs=%d",
		trials, parallel, perRun, float64(trials)/perRun.Seconds(), result.MemString(), float64(peak)/(1<<20), result.N)
}

func ptrVal(v *float64) any {
	if v == nil {
		return nil
	}
	return *v
}
