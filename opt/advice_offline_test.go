package opt

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	datasource "github.com/banbox/banbot/data/source"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/opt/repro"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/orm/ormtest"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/rtenv"
	_ "github.com/banbox/banbot/strat/examples"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// The offline fixture replays a synthetic, fully deterministic bar stream through a real BackTest (trader, order
// matching, ledger, equity sampling, report files) without a database or a network: offlineDB answers the queries of the
// history provider and the report from memory.

const (
	offTF    = "1h"
	offTFMS  = int64(3600 * 1000)
	offStart = int64(1_704_067_200_000) // 2024-01-01 00:00:00 UTC
	offWarm  = 200
	offBars  = 1500
	offEnd   = offStart + offBars*offTFMS
)

var offSymbols = []string{"BTC/USDT:USDT", "ETH/USDT:USDT", "SOL/USDT:USDT"}

type offlineVenue struct {
	banexg.Venue
	markets banexg.MarketMap
}

func newOfflineVenue() *offlineVenue {
	markets := make(banexg.MarketMap, len(offSymbols))
	for _, symbol := range offSymbols {
		base, quote, settle, _ := core.SplitSymbol(symbol)
		markets[symbol] = &banexg.Market{ID: symbol, Symbol: symbol, Base: base, Quote: quote, Settle: settle,
			Type: banexg.MarketLinear, Contract: true, Linear: true, Swap: true, Active: true, ContractSize: 1,
			Precision: &banexg.Precision{Amount: 0.001, Price: 0.0001, ModeAmount: banexg.PrecModeTickSize, ModePrice: banexg.PrecModeTickSize},
			Limits:    banexg.MarketLimits{Amount: banexg.LimitRange{Min: 0.001, Max: 1e8}, Cost: banexg.LimitRange{Min: 1, Max: 1e8}}}
	}
	base := &banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: "test", MarketType: banexg.MarketLinear, FullDay: true}, MarketStore: banexg.MarketStore{Markets: markets}}
	return &offlineVenue{Venue: base, markets: markets}
}

func (e *offlineVenue) GetMarket(symbol string) (*banexg.Market, *errs.Error) {
	if m := e.markets[symbol]; m != nil {
		return m, nil
	}
	return nil, errs.NewMsg(core.ErrInvalidSymbol, "unknown symbol %s", symbol)
}

func (e *offlineVenue) PrecPrice(_ *banexg.Market, p float64) (float64, *errs.Error) {
	return offRound(p), nil
}

func (e *offlineVenue) PrecAmount(_ *banexg.Market, a float64) (float64, *errs.Error) {
	return math.Floor(a*1000+1e-9) / 1000, nil
}

func (e *offlineVenue) PrecCost(_ *banexg.Market, c float64) (float64, *errs.Error) {
	return offRound(c), nil
}

func (e *offlineVenue) CalcMaintMargin(_ string, cost float64) (float64, *errs.Error) {
	return cost * 0.005, nil
}

func (e *offlineVenue) GetLeverage(string, float64, string) (float64, float64) { return 3, 20 }

func (e *offlineVenue) CalculateFee(_, _, _ string, amount, price float64, maker bool, _ map[string]any) (*banexg.Fee, *errs.Error) {
	cost := amount * price * 0.0005
	return &banexg.Fee{Currency: "USDT", Cost: cost, QuoteCost: cost, Rate: 0.0005, IsMaker: maker}, nil
}

func offRound(v float64) float64 { return math.Round(v*10000) / 10000 }

// offlineBars is a splitmix64 random walk per symbol; warm-up bars come first.
func offlineBars() [][]banexg.Kline {
	out := make([][]banexg.Kline, len(offSymbols))
	for si, price := range []float64{42000, 2300, 100} {
		seed := uint64(4099 + si*7919)
		unit := func() float64 {
			seed += 0x9E3779B97F4A7C15
			z := seed
			z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9
			z = (z ^ (z >> 27)) * 0x94D049BB133111EB
			return float64((z^(z>>31))>>11)/float64(1<<52) - 1
		}
		drift := 0.0
		for i := range offWarm + offBars {
			if i%72 == 0 {
				drift = unit() * 0.002
			}
			open := price
			mid := open * (1 + drift + 0.006*unit())
			last := mid * (1 + 0.004*unit())
			high := max(open, mid, last) * (1 + 0.001*math.Abs(unit()))
			low := min(open, mid, last) * (1 - 0.001*math.Abs(unit()))
			bar := banexg.Kline{Time: offStart + int64(i-offWarm)*offTFMS, Open: offRound(open), High: offRound(high),
				Low: offRound(low), Close: offRound(last), Volume: 100_000}
			bar.Quote = bar.Close * bar.Volume
			out[si] = append(out[si], bar)
			price = bar.Close
		}
	}
	return out
}

// offlineDB answers the statements of a run from memory: instruments, bars, funding rates and coverage. Any other
// statement is an error, so a run that starts to read something new fails instead of silently reading nothing.
type offlineDB struct {
	t    testing.TB
	bars [][]banexg.Kline
}

var (
	offBarTable = regexp.MustCompile(`FROM "?bar_crypto_(\w+)"?\s`)
	offBarSids  = regexp.MustCompile(`sid(?:=| IN \()([\d,]+)`)
	offBarStart = regexp.MustCompile(`time >= (\d+)`)
	offBarEnd   = regexp.MustCompile(`time < (\d+)`)
	offBarLimit = regexp.MustCompile(`LIMIT (\d+)`)
)

func (d *offlineDB) Exec(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
	if strings.HasPrefix(sql, "INSERT INTO symbol_alias ") {
		return pgconn.NewCommandTag("INSERT 0 1"), nil
	}
	return pgconn.CommandTag{}, fmt.Errorf("offline database: %s", sql)
}

func (d *offlineDB) CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error) {
	return 0, fmt.Errorf("offline database: copy")
}

func (d *offlineDB) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	if strings.HasPrefix(sql, "SELECT count(*)") && strings.HasSuffix(sql, " FROM adj_factors") {
		return ormtest.FakeRow{Vals: []any{int64(0), int64(0)}}
	}
	d.t.Logf("QUERYROW %s %v", sql, args)
	return ormtest.FakeRow{Err: fmt.Errorf("offline database: %s", sql)}
}

func (d *offlineDB) Query(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
	if strings.Contains(sql, " FROM instrument WHERE scope = ") {
		var rows [][]any
		for _, ins := range offlineInstruments() {
			rows = append(rows, ormtest.InstrumentRowValues(ins)[:36])
		}
		return ormtest.NewFakeRows(rows), nil
	}
	if strings.HasPrefix(sql, "SELECT sid, tbl, timeframe, start_ms, stop_ms, has_data") {
		return ormtest.NewFakeRows([][]any{{args[0], args[1], args[2], offStart - 365*24*offTFMS, offEnd + 365*24*offTFMS, true}}), nil
	}
	for _, empty := range []string{"symbol_alias", "adj_factors"} {
		if strings.Contains(sql, "FROM "+empty) {
			return ormtest.NewFakeRows(nil), nil
		}
	}
	if m := offBarTable.FindStringSubmatch(sql); m != nil && strings.Contains(sql, `"open"`) {
		return d.queryBars(sql, m[1]), nil
	}
	if strings.Contains(sql, `FROM "funding_rate_8h"`) {
		sid, start, end := args[0].(int32), args[1].(int64), args[2].(int64)
		var rows [][]any
		for ts := offStart; ts < end; ts += 8 * offTFMS {
			if ts >= start {
				rows = append(rows, []any{sid, ts, ts + 8*offTFMS, 0.0001})
			}
		}
		return ormtest.NewFakeRows(rows), nil
	}
	d.t.Logf("QUERY %s %v", sql, args)
	return nil, fmt.Errorf("offline database: %s", sql)
}

// queryBars selects from the stored bars of a timeframe.
func (d *offlineDB) queryBars(sql, tf string) pgx.Rows {
	number := func(re *regexp.Regexp, missing int64) int64 {
		m := re.FindStringSubmatch(sql)
		if m == nil {
			return missing
		}
		v, _ := strconv.ParseInt(m[1], 10, 64)
		return v
	}
	start, end, limit := number(offBarStart, 0), number(offBarEnd, math.MaxInt64), int(number(offBarLimit, 0))
	withSid := strings.Contains(sql, `"sid"`)
	var rows [][]any
	for _, text := range strings.Split(offBarSids.FindStringSubmatch(sql)[1], ",") {
		sid, _ := strconv.Atoi(text)
		for _, b := range d.tfBars(sid, tf) {
			if b.Time < start || b.Time >= end {
				continue
			}
			row := []any{b.Time, b.Open, b.High, b.Low, b.Close, b.Volume, b.Quote, b.BuyVolume, b.TradeNum}
			if withSid {
				row = append(row, int32(sid))
			}
			rows = append(rows, row)
		}
	}
	if strings.Contains(sql, "ORDER BY time DESC") {
		slices.Reverse(rows)
	}
	if limit > 0 && len(rows) > limit {
		rows = rows[:limit]
	}
	return ormtest.NewFakeRows(rows)
}

// tfBars are the stored bars of a timeframe: 1h, and 1d built from it; there are no smaller ones.
func (d *offlineDB) tfBars(sid int, tf string) []banexg.Kline {
	if tf == offTF {
		return d.bars[sid-1]
	}
	if tf != "1d" {
		return nil
	}
	var out []banexg.Kline
	for _, b := range d.bars[sid-1] {
		day := b.Time - b.Time%(24*offTFMS)
		if len(out) == 0 || out[len(out)-1].Time != day {
			b.Time = day
			out = append(out, b)
			continue
		}
		last := &out[len(out)-1]
		last.High, last.Low, last.Close = max(last.High, b.High), min(last.Low, b.Low), b.Close
		last.Volume, last.Quote = last.Volume+b.Volume, last.Quote+b.Quote
	}
	return out
}

func offlineInstruments() []*orm.Instrument {
	var out []*orm.Instrument
	for i, symbol := range offSymbols {
		base, quote, settle, _ := core.SplitSymbol(symbol)
		out = append(out, &orm.Instrument{ID: int32(i + 1), Scope: "test", Kind: orm.KindPerp, Symbol: symbol, Asset: banexg.AssetCrypto,
			Base: base, Quote: quote, Settle: settle, Multiplier: 1, Tick: 0.0001, Lot: 0.001, MinQty: 0.001, Fractional: true, CalendarID: "24x7",
			Maker: 0.0005, Taker: 0.0005, MaxLeverage: 20, ListMs: offStart - 365*24*offTFMS,
			Rules: orm.InsRules{QtyStep: 0.001, MinNotional: 1}})
	}
	return out
}

type offlineRun struct {
	bt     *BackTest
	dir    string
	orders []*ormo.InOutOrder
}

// newOfflineBackTest builds the BackTest of one strategy on the offline market. change edits its configuration.
func newOfflineBackTest(t testing.TB, strategy string, change func(*config.Config), options ...core.Option) (*BackTest, *errs.Error) {
	t.Helper()
	state, stateErr := core.NewState(nil, options...)
	if stateErr != nil {
		t.Fatal(stateErr)
	}
	t.Cleanup(state.Close)
	state.SetMode(core.ModeBacktest)
	state.SetEnv(core.EnvDryRun)
	clock := btime.NewClockState(true, nil)
	clock.SetTimeMS(offStart)
	storage := ormStorage.NewStorage(nil, false, t.Name())
	storage.TestDB = &offlineDB{t: t, bars: offlineBars()}
	symbols := ormCatalog.NewCatalogWithStorage(storage, ormCatalog.NewSIDAllocator(), "test")
	for _, ins := range offlineInstruments() {
		if err := symbols.CacheChecked(ins); err != nil {
			t.Fatal(err)
		}
	}
	account := &config.AccountConfig{Leverage: 3, MaxOpenOrders: 20}
	cfg := &config.Config{
		Name: "offline", DisplayTimezone: "UTC", Markets: config.SingleMarket("crypto", "test", banexg.MarketLinear), BaseCurrency: "USDT",
		StakeAmount: 500, Leverage: 3, OpenVolRate: 1, BTNetCost: 15, BTSlippageBps: 2, MaxOpenOrders: 20,
		WalletAmounts: map[string]float64{"USDT": 10_000}, Accounts: map[string]*config.AccountConfig{"default": account},
		RunTimeframes: []string{offTF}, Pairs: offSymbols, Policies: []*config.RunPolicyConfig{{Name: strategy}},
		TimeRange: &config.TimeTuple{StartMS: offStart, EndMS: offEnd},
	}
	if change != nil {
		change(cfg)
	}
	deps := completeBacktestDepsForTest(&biz.RuntimeDeps{Catalog: datasource.NewDataSourceCatalog(), Env: &rtenv.Env{Core: state, Clock: clock, Symbols: symbols, Storage: storage,
		Config: config.NewSpecWithDirs(cfg, t.TempDir(), ""), Markets: exgmarket.MarketsOf(newOfflineVenue())}})
	deps.Orders.SetTask("default", &ormo.BotTask{ID: 1})
	bt, err := NewBackTest(deps, BacktestOptions{Mode: ModeFull, OutDir: t.TempDir()})
	if err != nil {
		return nil, err
	}
	t.Cleanup(bt.dp.Terminate)
	return bt, nil
}

func runOffline(t testing.TB, strategy string, change func(*config.Config)) *offlineRun {
	t.Helper()
	bt, err := newOfflineBackTest(t, strategy, change)
	if err == nil {
		err = bt.RunContext(context.Background())
	}
	if err != nil {
		t.Fatal(err)
	}
	return &offlineRun{bt: bt, dir: bt.OutDir, orders: bt.historyOrders()}
}

func (r *offlineRun) file(t testing.TB, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(r.dir, name))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// equity is the equity curve of the report at full precision, one sample a line, and the final balance.
func (r *offlineRun) equity(t testing.TB) []byte {
	t.Helper()
	var detail struct {
		FinBalance float64 `json:"finBalance"`
		Plots      struct {
			Labels []string  `json:"labels"`
			Real   []float64 `json:"real"`
		} `json:"plots"`
	}
	if err := json.Unmarshal(r.file(t, "detail.json"), &detail); err != nil {
		t.Fatal(err)
	}
	if len(detail.Plots.Real) < 100 || len(detail.Plots.Real) != len(detail.Plots.Labels) {
		t.Fatalf("%d equity samples, %d labels", len(detail.Plots.Real), len(detail.Plots.Labels))
	}
	var out bytes.Buffer
	for i, v := range detail.Plots.Real {
		fmt.Fprintf(&out, "%s %s\n", detail.Plots.Labels[i], strconv.FormatFloat(v, 'g', -1, 64))
	}
	fmt.Fprintf(&out, "final %s\n", strconv.FormatFloat(detail.FinBalance, 'g', -1, 64))
	return out.Bytes()
}

// requireSameRun fails unless both runs have byte-identical orders and equity.
func requireSameRun(t *testing.T, got, want *offlineRun) {
	t.Helper()
	if !bytes.Equal(got.file(t, "orders.csv"), want.file(t, "orders.csv")) {
		diff, err := repro.CompareOrderDirs(want.dir, got.dir, nil)
		t.Fatalf("orders differ: %+v %v", diff, err)
	}
	if !bytes.Equal(got.equity(t), want.equity(t)) {
		t.Fatal("the orders are the same, the equity differs")
	}
}

// offStrategies are a single-symbol strategy (long and short), a batch strategy, one with a stop loss
// and one with every other kind of order.
var offStrategies = []string{"examples:ma_cross", "examples:rank_pick", "examples:session_breakout", offKinds}

// offName is a strategy name without its group.
func offName(name string) string { return name[strings.IndexByte(name, ':')+1:] }

// TestBacktestUnchangedWithoutAdvice compares the orders and the equity of the example strategies with the results
// of an engine that has no advice gate. UPDATE_ADVICE_BASELINE=1 records them again; that is only right for an
// intended change of the engine's results, never for a change of the gate. The files hold what arm64 computes, byte
// for byte; other architectures may fuse floating point operations differently and compare within the tolerances of
// opt/repro.
func TestBacktestUnchangedWithoutAdvice(t *testing.T) {
	for _, name := range offStrategies {
		t.Run(offName(name), func(t *testing.T) {
			run := runOffline(t, name, nil)
			if len(run.orders) < 20 {
				t.Fatalf("only %d orders", len(run.orders))
			}
			dir := filepath.Join("testdata", "advice_off", offName(name))
			files := map[string][]byte{"orders.csv": run.file(t, "orders.csv"), "equity.txt": run.equity(t)}
			for file, got := range files {
				path := filepath.Join(dir, file+".gz")
				if os.Getenv("UPDATE_ADVICE_BASELINE") == "1" {
					writeGzip(t, path, got)
					continue
				}
				want := readGzip(t, path)
				if bytes.Equal(got, want) {
					continue
				}
				if runtime.GOARCH == "arm64" {
					t.Errorf("%s differs from the recorded run", file)
				}
				if file == "orders.csv" {
					diff, err := repro.CompareOrders(bytes.NewReader(want), bytes.NewReader(got), nil)
					if err != nil || !diff.Equal {
						t.Errorf("%+v %v", diff, err)
					}
				} else if !nearEquity(string(got), string(want)) {
					t.Error("the equity curve differs from the recorded run")
				}
			}
		})
	}
}

func nearEquity(got, want string) bool {
	a, b := strings.Fields(got), strings.Fields(want)
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] == b[i] {
			continue
		}
		x, xErr := strconv.ParseFloat(a[i], 64)
		y, yErr := strconv.ParseFloat(b[i], 64)
		if xErr != nil || yErr != nil || math.Abs(x-y) > 1e-9*math.Abs(y) {
			return false
		}
	}
	return true
}

func writeGzip(t *testing.T, path string, data []byte) {
	t.Helper()
	var buf bytes.Buffer
	zw, _ := gzip.NewWriterLevel(&buf, gzip.BestCompression)
	_, _ = zw.Write(data)
	_ = zw.Close()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
}

func readGzip(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	zr, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	if data, err = io.ReadAll(zr); err != nil {
		t.Fatal(err)
	}
	return data
}
