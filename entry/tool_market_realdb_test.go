package entry

import (
	"archive/zip"
	"context"
	"encoding/csv"
	"fmt"
	"github.com/banbox/banbot/orm/archive"
	"github.com/banbox/banbot/tools/dataio"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/orm/schemas"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/series"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// The kline data tools (--market) on the real databases (TimescaleDB and QuestDB): two markets of one runtime list
// the SAME symbol on different venues (two instruments with different sids and different bars). A tool that is
// given one market must read, aggregate, correct and delete exactly the rows of that market's instrument and leave
// the other market's rows of the same symbol intact; with several markets and no --market it fails with the typed
// error before touching anything. Switch and URLs: see e2e_realdb_harness_test.go (BANBOT_TEST_INTEGRATION=1,
// BANBOT_TEST_PG_URL, BANBOT_TEST_QDB_URL). QuestDB tables are WAL tables: every read that depends on a write or
// a delete first waits until the expected rows are visible (AGENTS.md).

const toolMarketBars = 360 // six hours of 1m bars

// toolMarketEnv seeds two markets (a: binance, b: bybit, both crypto spot) that list the same symbol.
type toolMarketEnv struct {
	*e2eEnv
	symbol string
	insA   *orm.Instrument
	insB   *orm.Instrument
	fromMS int64
	config string
}

func newToolMarketEnv(t *testing.T, b e2eBackend) *toolMarketEnv {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	t.Cleanup(cancel)
	tag := "TM" + strings.ToUpper(strconv.FormatInt(time.Now().UnixNano()/1000, 36))
	b, dir := e2eIsolate(t, b, tag)
	dbCfg := &config.DatabaseConfig{Url: b.URL, DbType: b.DBType, AutoCreate: true, Migrate: true, MaxPoolSize: 30}
	storage, err := ormStorage.OpenStorage(ctx, dbCfg, dir)
	if err != nil {
		t.Fatalf("open %s: %v", b.Name, err)
	}
	t.Cleanup(storage.Close)
	if err := storage.EnsureSchema(ctx, dbCfg, schemas.RefSteps()); err != nil {
		t.Fatalf("ensure schema: %v", err)
	}
	env := &e2eEnv{T: t, Backend: b, Tag: tag, DataDir: dir, Ctx: ctx, Storage: storage, DB: dbCfg,
		Catalog:   catalog.NewCatalogWithStorage(storage, catalog.NewSIDAllocatorForStorage(storage.Identity(), dir), ""),
		venues:    map[string]*e2eVenue{},
		snapshots: map[string]map[string]any{}}
	if err := catalog.BindExSymbolRecoveryDir(env.Catalog, dir); err != nil {
		t.Fatal(err)
	}
	te := &toolMarketEnv{e2eEnv: env, symbol: "BTC" + tag + "/USDT", fromMS: time.Date(2024, 3, 4, 0, 0, 0, 0, time.UTC).UnixMilli()}
	mk := func() *banexg.Market {
		return &banexg.Market{ID: "BTC" + tag, Symbol: te.symbol, Base: "BTC" + tag, Quote: "USDT", Settle: "USDT",
			Type: banexg.MarketSpot, Spot: true, Asset: banexg.AssetCrypto, Active: true, ContractSize: 1, Taker: 0.001, Maker: 0.001,
			Created:   1_500_000_000_000,
			Precision: &banexg.Precision{Amount: 0.0001, Price: 0.01, ModeAmount: banexg.PrecModeTickSize, ModePrice: banexg.PrecModeTickSize},
			Limits:    banexg.MarketLimits{Amount: banexg.LimitRange{Min: 0.0001, Max: 1e9}}}
	}
	va := env.Venue("binance", banexg.MarketSpot, mk())
	vb := env.Venue("bybit", banexg.MarketSpot, mk())
	te.insA = env.Seed(va)[te.symbol]
	te.insB = env.Seed(vb)[te.symbol]
	if te.insA.ID == te.insB.ID {
		t.Fatalf("the two markets share sid %d", te.insA.ID)
	}
	for _, c := range []struct {
		ins  *orm.Instrument
		base float64
	}{{te.insA, 100}, {te.insB, 200}} {
		bars := make([]e2eBar, 0, toolMarketBars)
		for i := 0; i < toolMarketBars; i++ {
			p := c.base + float64(i%10)
			bars = append(bars, e2eBar{MS: te.fromMS + int64(i)*60_000, O: p, H: p + 1, L: p - 1, C: p})
		}
		env.InsertBars(c.ins, "1m", bars)
	}
	te.config = env.configText(&e2eSetup{
		Config:    "markets:\n  a: {venue: binance, type: spot, profile: crypto}\n  b: {venue: bybit, type: spot, profile: crypto}\nbase_currency: USDT\nwallet_amounts: {USDT: 10000}\naccounts: {default: {leverage: 1}}\n",
		TimeStart: "20240304", TimeEnd: "20240305"})
	return te
}

// toolArgs is one invocation of a market tool: the process, the market label and the tool selections.
type toolArgs struct {
	Process
	Market, Out string
	Pairs, TFs  []string
	Force       bool
}

func (te *toolMarketEnv) args(market string) *toolArgs {
	return &toolArgs{Process: Process{Load: config.LoadOptions{NoDefault: true, DataDir: te.DataDir, ConfigData: te.config}, NetOff: true}, Market: market}
}

func (a *toolArgs) export() *errs.Error {
	return RunExportKlines(a.Process, a.Market, dataio.ExportOptions{Out: a.Out, Pairs: a.Pairs, TimeFrames: a.TFs})
}
func (a *toolArgs) purge() *errs.Error {
	return RunPurgeKlines(a.Process, a.Market, dataio.PurgeOptions{Pairs: a.Pairs, TimeFrames: a.TFs})
}
func (a *toolArgs) agg() *errs.Error {
	return AggKlineBigs(a.Process, a.Market, dataio.AggOptions{Pairs: a.Pairs, TimeFrames: a.TFs})
}
func (a *toolArgs) adjExport() *errs.Error {
	return RunExportAdjFactors(a.Process, a.Market, dataio.AdjExportOptions{Out: a.Out, Pairs: a.Pairs})
}
func (a *toolArgs) adjCalc() *errs.Error {
	return RunKlineAdjFactors(a.Process, a.Market, series.AdjFactorOptions{OutPath: a.Out})
}
func (a *toolArgs) correct() *errs.Error {
	return RunKlineCorrect(a.Process, a.Market, series.KlineSyncOptions{Pairs: a.Pairs, Force: a.Force})
}
func (a *toolArgs) repair() *errs.Error {
	return RunRepairKlineRanges(a.Process, a.Market, a.TFs)
}
func (a *toolArgs) verify() *errs.Error {
	return RunVerifyData(a.Process, a.Market, archive.VerifyOptions{Pairs: a.Pairs})
}

// count polls until the stored bars of an instrument/timeframe number want (WAL tables are write-then-read-async;
// a delete or rewrite becomes visible the same way), failing after the deadline.
func (te *toolMarketEnv) waitCount(ins *orm.Instrument, tf string, want int) {
	te.T.Helper()
	q, release := te.QueriesOn(te.venues[ins.Scope])
	defer release()
	deadline := time.Now().Add(60 * time.Second)
	got := -1
	for {
		rows, err := series.On(q).Read(context.Background(), series.ReadRequest{Ins: ins, TimeFrame: tf, StartMS: te.fromMS - 3_600_000, EndMS: te.fromMS + 24*3_600_000, Limit: 0, WithUnfinished: false})
		if err == nil {
			got = len(rows)
			if got == want {
				return
			}
		}
		if time.Now().After(deadline) {
			te.T.Fatalf("%s %s (sid %d): %d rows visible, want %d (err=%v)", ins.Symbol, tf, ins.ID, got, want, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// waitGone waits until the instrument has no recorded data range for the timeframe. A purge is a logical delete:
// the coverage ranges go at once, and QuestDB keeps the physical rows until a later rewrite (a purge of less than
// half of a shared table skips it), so raw row counts cannot prove it; the rows are masked by the missing range.
func (te *toolMarketEnv) waitGone(ins *orm.Instrument, tf string) {
	te.T.Helper()
	q, release := te.QueriesOn(te.venues[ins.Scope])
	defer release()
	deadline := time.Now().Add(60 * time.Second)
	for {
		start, stop := series.On(q).GetKlineRange(context.Background(), ins.ID, tf)
		if start == 0 && stop == 0 {
			return
		}
		if time.Now().After(deadline) {
			te.T.Fatalf("%s %s (sid %d): data range %d-%d still recorded after the purge", ins.Symbol, tf, ins.ID, start, stop)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// settled asserts a count that must STAY the same (the rows of the market a tool must not touch): it is read twice,
// a visibility delay may not hide a deletion.
func (te *toolMarketEnv) settled(ins *orm.Instrument, tf string, want int) {
	te.T.Helper()
	te.waitCount(ins, tf, want)
	time.Sleep(500 * time.Millisecond)
	te.waitCount(ins, tf, want)
}

func toolMarketTyped(t *testing.T, what string, err *errs.Error) {
	t.Helper()
	if err == nil || err.Code != errs.CodeNotSupport || !strings.Contains(err.Short(), "a, b") || !strings.Contains(err.Short(), "--market") {
		t.Fatalf("%s without --market on two markets = %v, want the typed not-supported error naming the markets", what, err)
	}
}

func TestKlineToolsActOnTheSelectedMarketRealDB(t *testing.T) {
	for _, b := range e2eBackends(t) {
		b := b
		t.Run(b.Name, func(t *testing.T) {
			te := newToolMarketEnv(t, b)
			sym := te.symbol

			// several markets and no --market: a typed error, nothing is touched
			out := t.TempDir()
			mkArgs := func(market string) *toolArgs {
				a := te.args(market)
				a.Out, a.Pairs, a.TFs = out, []string{sym}, []string{"1m"}
				return a
			}
			toolMarketTyped(t, "export", mkArgs("").export())
			toolMarketTyped(t, "purge", mkArgs("").purge())
			toolMarketTyped(t, "agg", mkArgs("").agg())
			toolMarketTyped(t, "adj-export", mkArgs("").adjExport())
			toolMarketTyped(t, "adj-calc", mkArgs("").adjCalc())
			forced := mkArgs("")
			forced.Force = true
			toolMarketTyped(t, "correct", forced.correct())
			toolMarketTyped(t, "repair-ranges", mkArgs("").repair())
			toolMarketTyped(t, "verify", mkArgs("").verify())
			te.settled(te.insA, "1m", toolMarketBars)
			te.settled(te.insB, "1m", toolMarketBars)
			if err := mkArgs("c").export(); err == nil || err.Code != errs.CodeParamInvalid {
				t.Fatalf("unknown market = %v, want a param error", err)
			}

			// export: only the selected market's instrument is read
			for _, c := range []struct {
				market string
				base   float64
			}{{"a", 100}, {"b", 200}} {
				dir := filepath.Join(out, c.market)
				a := mkArgs(c.market)
				a.Out = dir
				if err := a.export(); err != nil {
					t.Fatalf("export market %s: %v", c.market, err)
				}
				rows := readToolCSV(t, filepath.Join(dir, strings.ReplaceAll(sym, "/", "_")+"_1m.zip"))
				if len(rows) != toolMarketBars {
					t.Fatalf("export market %s: %d rows, want %d", c.market, len(rows), toolMarketBars)
				}
				for _, row := range rows {
					open, perr := strconv.ParseFloat(row[1], 64)
					if perr != nil || open < c.base || open >= c.base+10 {
						t.Fatalf("export market %s: row %v is not of market %s's instrument", c.market, row, c.market)
					}
				}
			}
			// export without pairs: the market's whole instrument list, not the other market's same symbol
			all := mkArgs("b")
			all.Pairs, all.Out = nil, filepath.Join(out, "all_b")
			if err := all.export(); err != nil {
				t.Fatalf("export all of market b: %v", err)
			}
			rows := readToolCSV(t, filepath.Join(all.Out, strings.ReplaceAll(sym, "/", "_")+"_1m.zip"))
			if len(rows) != toolMarketBars || !strings.HasPrefix(rows[0][1], "20") {
				t.Fatalf("export all of market b = %d rows %v", len(rows), rows[0])
			}

			// agg: only market a's instrument gets the coarser bars
			agg := mkArgs("a")
			agg.TFs = []string{"1m"}
			if err := agg.agg(); err != nil {
				t.Fatalf("agg market a: %v", err)
			}
			te.waitCount(te.insA, "5m", toolMarketBars/5)
			te.waitCount(te.insA, "1h", toolMarketBars/60)
			te.settled(te.insB, "5m", 0)
			te.settled(te.insB, "1h", 0)

			// correct (timeframe synchronization): only market b's instrument is brought up to date
			cor := mkArgs("b")
			cor.Force = true
			if err := cor.correct(); err != nil {
				t.Fatalf("correct market b: %v", err)
			}
			te.waitCount(te.insB, "5m", toolMarketBars/5)
			te.settled(te.insA, "5m", toolMarketBars/5)

			// purge: market a's rows go, market b's rows of the same symbol stay
			purge := mkArgs("a")
			purge.Pairs, purge.TFs = nil, []string{"1m", "5m"}
			answerStdin(t, "y\n", func() {
				if err := purge.purge(); err != nil {
					t.Fatalf("purge market a: %v", err)
				}
			})
			te.waitGone(te.insA, "1m")
			te.waitGone(te.insA, "5m")
			te.settled(te.insB, "1m", toolMarketBars)
			te.settled(te.insB, "5m", toolMarketBars/5)
			te.settled(te.insA, "1h", toolMarketBars/60) // a timeframe the purge did not name stays
		})
	}
}

func readToolCSV(t *testing.T, path string) [][]string {
	t.Helper()
	archive, err := zip.OpenReader(path)
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	if len(archive.File) != 1 {
		t.Fatalf("%s holds %d files, want one csv", path, len(archive.File))
	}
	file, err := archive.File[0].Open()
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	rows, err := csv.NewReader(file).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) > 0 {
		if _, perr := strconv.ParseFloat(rows[0][1], 64); perr != nil {
			rows = rows[1:] // a header line
		}
	}
	return rows
}

// answerStdin runs fn with os.Stdin reading the given text (the confirmation prompt of a destructive tool).
func answerStdin(t *testing.T, text string, fn func()) {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	old := os.Stdin
	os.Stdin = r
	defer func() { os.Stdin = old; r.Close() }()
	if _, err := fmt.Fprint(w, text); err != nil {
		t.Fatal(err)
	}
	w.Close()
	fn()
}
