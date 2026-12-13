package entry

// Scenario (a): crypto spot and linear perpetuals, regression against the golden files of biz.TestBacktestCryptoGolden
// (biz/trader/testdata/bt_baseline, never modified). The workload (six symbols, 4000 15m bars, four strategies, delist and
// data-gap symbols) is the one of biz/bt_baseline_test.go, but the bars live in a real database and the run goes
// through runExplicitBackTest: venue sessions (real binance adapter on a market snapshot), instrument master and bars read
// from the database, feeder, strategies, order manager, ledger, report. The golden orders must come out of that
// path with the same entries, exits, fees and profits.

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"github.com/banbox/banbot/strat/engine"
	"io"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	ta "github.com/banbox/banta"
)

const (
	glTF       = "15m"
	glTFMS     = int64(15 * 60 * 1000)
	glStartMS  = int64(1_704_067_200_000) // 2024-01-01 00:00:00 UTC
	glWarmBars = 40
	glBars     = 4000
)

var glSyms []string

type glBar struct {
	sym        int
	ms         int64
	o, h, l, c float64
	warm       bool
}

// glRand is a fixed splitmix64 generator: the workload must not depend on the
// Go release's math/rand stream.
type glRand struct{ s uint64 }

func (r *glRand) next() uint64 {
	r.s += 0x9E3779B97F4A7C15
	z := r.s
	z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9
	z = (z ^ (z >> 27)) * 0x94D049BB133111EB
	return z ^ (z >> 31)
}

// unit returns a value in [-1, 1).
func (r *glRand) unit() float64 { return float64(r.next()>>11)/float64(1<<52) - 1 }

func glRound(v float64) float64 { return math.Round(v*10000) / 10000 }

// glGenBars builds the time-ordered bar stream. Symbol 4 stops trading at 60%
// of the range (delist) and symbol 5 has a three-day hole (data gap).
func glGenBars() []glBar {
	bases := []float64{42000, 2300, 100, 0.6, 0.08, 15}
	perSym := make([][]glBar, len(glSyms))
	for si := range glSyms {
		rng := &glRand{s: uint64(1000 + si*7919)}
		price := bases[si]
		drift := 0.0
		total := glWarmBars + glBars
		bars := make([]glBar, 0, total)
		for i := 0; i < total; i++ {
			idx := i - glWarmBars
			if si == 4 && idx >= glBars*6/10 {
				break
			}
			if si == 5 && idx >= glBars/2 && idx < glBars/2+288 {
				continue
			}
			if i%240 == 0 {
				drift = rng.unit() * 0.0012
			}
			vol := 0.004 + 0.003*math.Abs(rng.unit())
			o := price
			p1 := o * (1 + drift + vol*rng.unit())
			p2 := p1 * (1 + drift + vol*rng.unit())
			c := p2 * (1 + vol*0.5*rng.unit())
			h := math.Max(math.Max(o, p1), math.Max(p2, c)) * (1 + 0.0005*math.Abs(rng.unit()))
			l := math.Min(math.Min(o, p1), math.Min(p2, c)) * (1 - 0.0005*math.Abs(rng.unit()))
			o, h, l, c = glRound(o), glRound(h), glRound(l), glRound(c)
			if l <= 0 {
				l = 0.0001
			}
			bars = append(bars, glBar{sym: si, ms: glStartMS + int64(idx)*glTFMS, o: o, h: h, l: l, c: c, warm: idx < 0})
			price = c
		}
		perSym[si] = bars
	}
	var all []glBar
	for _, bars := range perSym {
		all = append(all, bars...)
	}
	sort.SliceStable(all, func(a, b int) bool {
		if all[a].ms != all[b].ms {
			return all[a].ms < all[b].ms
		}
		return all[a].sym < all[b].sym
	})
	return all
}

var glRegisterOnce sync.Once

func glRegisterStrategies() {
	glRegisterOnce.Do(func() {
		// Market entries with fixed stop-loss/take-profit, closed on the reverse cross.
		strat.RegisterStrategy("bl:ma_cross", func(_ *config.RunPolicyConfig) *strat.TradeStrat {
			return &strat.TradeStrat{
				Spec: strat.Spec{
					WarmupNum:     glWarmBars,
					RunTimeFrames: []string{glTF},
				},
				Handlers: strat.Handlers{
					OnBar: func(s *strat.StratJob) {
						e := s.Env
						fast, slow := ta.SMA(e.Close, 7), ta.SMA(e.Close, 25)
						c := e.Close.Get(0)
						up := fast.Get(0) > slow.Get(0) && fast.Get(1) <= slow.Get(1)
						down := fast.Get(0) < slow.Get(0) && fast.Get(1) >= slow.Get(1)
						if up {
							_ = engine.Of(s).SubmitExit(&strat.ExitReq{Tag: "cross_dn", Dirt: core.OdDirtShort})
							_ = engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "cross_up", StopLossVal: c * 0.02, TakeProfitVal: c * 0.035})
						} else if down {
							_ = engine.Of(s).SubmitExit(&strat.ExitReq{Tag: "cross_up", Dirt: core.OdDirtLong})
							_ = engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "cross_dn", Short: true, StopLossVal: c * 0.02, TakeProfitVal: c * 0.035})
						}
					},
				},
			}
		})
		// Limit entries that expire, with a two-rung take-profit ladder and breakeven stop.
		strat.RegisterStrategy("bl:pullback", func(_ *config.RunPolicyConfig) *strat.TradeStrat {
			return &strat.TradeStrat{
				Spec: strat.Spec{
					WarmupNum:     glWarmBars,
					RunTimeFrames: []string{glTF},
					EachMaxLong:   2,
					EachMaxShort:  2,
				},
				Handlers: strat.Handlers{
					OnBar: func(s *strat.StratJob) {
						e := s.Env
						if e.BarNum%6 != 0 {
							return
						}
						c := e.Close.Get(0)
						ma := ta.SMA(e.Close, 20).Get(0)
						short := c < ma
						limit, sl := c*0.994, c*0.975
						if short {
							limit, sl = c*1.006, c*1.025
						}
						_ = engine.Of(s).SubmitEnter(&strat.EnterReq{
							Tag: "pull", Short: short, Limit: limit, StopBars: 4, StopLoss: sl,
							TakeProfits: []strat.TakeProfitTarget{
								{Rate: 0.012, ExitRate: 0.5, MoveSLToBreakeven: true, Tag: "tp1"},
								{Rate: 0.03, ExitRate: 0.5, Tag: "tp2"},
							},
						})
					},
				},
			}
		})
		// OCO stop entries on both sides of the recent range with a trailing stop.
		strat.RegisterStrategy("bl:breakout", func(_ *config.RunPolicyConfig) *strat.TradeStrat {
			return &strat.TradeStrat{
				Spec: strat.Spec{
					WarmupNum:     glWarmBars,
					RunTimeFrames: []string{glTF},
					EachMaxLong:   1,
					EachMaxShort:  1,
				},
				Handlers: strat.Handlers{
					OnBar: func(s *strat.StratJob) {
						e := s.Env
						if e.BarNum%10 != 0 || s.Orders().Count(0) > 0 {
							return
						}
						hi := ta.Highest(e.High, 20).Get(0)
						lo := ta.Lowest(e.Low, 20).Get(0)
						group := "brk" + strconv.Itoa(e.BarNum)
						_ = engine.Of(s).SubmitEnter(&strat.EnterReq{
							Tag: "brk_up", Stop: hi * 1.001, OCOGroup: group, StopBars: 8,
							StopLoss: hi * 0.98, ActivationPrice: hi * 1.012, CallbackPct: 0.8,
						})
						_ = engine.Of(s).SubmitEnter(&strat.EnterReq{
							Tag: "brk_dn", Short: true, Stop: lo * 0.999, OCOGroup: group, StopBars: 8,
							StopLoss: lo * 1.02, ActivationPrice: lo * 0.988, CallbackPct: 0.8,
						})
					},
				},
			}
		})
		// Order-change driven limit exits plus timed partial and custom exits.
		strat.RegisterStrategy("bl:scalp", func(_ *config.RunPolicyConfig) *strat.TradeStrat {
			return &strat.TradeStrat{
				Spec: strat.Spec{
					WarmupNum:     glWarmBars,
					RunTimeFrames: []string{glTF},
					EachMaxLong:   3,
				},
				Handlers: strat.Handlers{
					OnBar: func(s *strat.StratJob) {
						e := s.Env
						if e.BarNum%4 == 0 && e.Close.Get(0) < e.Close.Get(3) {
							_ = engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "dip", LegalCost: 150})
						}
						if e.BarNum%16 == 8 {
							_ = engine.Of(s).SubmitExit(&strat.ExitReq{Tag: "half", Dirt: core.OdDirtLong, ExitRate: 0.5, FilledOnly: true})
						}
					},
					OnOrderChange: func(s *strat.StratJob, od *ormo.InOutOrder, chgType int) {
						if chgType == strat.OdChgEnterFill && od.EnterTag == "dip" {
							_ = engine.Of(s).SubmitExit(&strat.ExitReq{
								Tag: "scalp_tp", OrderID: od.ID, Dirt: core.OdDirtLong, Limit: od.Enter.Average * 1.008,
							})
						}
					},
					OnCheckExit: func(s *strat.StratJob, od *ormo.InOutOrder) []strat.Opt {
						if od.Status == ormo.InOutStatusFullEnter && s.Env.TimeStop-od.EnterAt > 40*glTFMS {
							return []strat.Opt{strat.Tag("timeout")}
						}
						return nil
					},
				},
			}
		})
	})
}

// glNum prints 10 significant digits; glSameLine applies the tolerance.
func glNum(v float64) string { return strconv.FormatFloat(v, 'g', 10, 64) }

func glDumpEx(out *strings.Builder, name string, ex *ormo.ExOrder) {
	if ex == nil {
		fmt.Fprintf(out, " %s=nil", name)
		return
	}
	fmt.Fprintf(out, " %s={%s %s create=%d update=%d price=%s avg=%s amt=%s filled=%s status=%d fee=%s feeq=%s}",
		name, ex.OrderType, ex.Side, ex.CreateAt, ex.UpdateAt, glNum(ex.Price), glNum(ex.Average),
		glNum(ex.Amount), glNum(ex.Filled), ex.Status, glNum(ex.Fee), glNum(ex.FeeQuote))
}

func glDumpOrder(out *strings.Builder, od *ormo.InOutOrder) {
	fmt.Fprintf(out, "#%d %s %s %s short=%t status=%d tag=%s exit=%s lev=%s enterAt=%d exitAt=%d init=%s cost=%s profit=%s rate=%s",
		od.ID, od.Symbol, od.Timeframe, od.Strategy, od.Short, od.Status, od.EnterTag, od.ExitTag, glNum(od.Leverage),
		od.EnterAt, od.ExitAt, glNum(od.InitPrice), glNum(od.QuoteCost), glNum(od.Profit), glNum(od.ProfitRate))
	glDumpEx(out, "enter", od.Enter)
	glDumpEx(out, "exit", od.Exit)
	keys := make([]string, 0, len(od.Info))
	for k := range od.Info {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out.WriteString(" info={")
	for i, k := range keys {
		if i > 0 {
			out.WriteByte(' ')
		}
		val := od.Info[k]
		if f, ok := val.(float64); ok {
			fmt.Fprintf(out, "%s=%s", k, glNum(f))
			continue
		}
		raw, _ := json.Marshal(val)
		fmt.Fprintf(out, "%s=%s", k, raw)
	}
	out.WriteString("}\n")
}

// glSameLine reports whether two dump lines agree. Numeric fields may differ by
// a relative 1e-7: the engine sums floats in map order, so the last bits are
// not reproducible between runs, while any behavioural change moves a price,
// amount, fee or timestamp by far more.
func glSameLine(got, want string) bool {
	if got == want {
		return true
	}
	gf, wf := glFields(got), glFields(want)
	if len(gf) != len(wf) {
		return false
	}
	for i := range gf {
		if gf[i] == wf[i] {
			continue
		}
		g, gErr := strconv.ParseFloat(gf[i], 64)
		w, wErr := strconv.ParseFloat(wf[i], 64)
		if gErr != nil || wErr != nil {
			return false
		}
		if math.Abs(g-w) > 1e-7*math.Max(math.Abs(g), math.Abs(w))+1e-9 {
			return false
		}
	}
	return true
}

func glFields(line string) []string {
	return strings.FieldsFunc(line, func(r rune) bool {
		return r == ' ' || r == '=' || r == '{' || r == '}' || r == ',' || r == ':' || r == '"'
	})
}

// glVariant is one golden workload: the market it runs on and the golden file prefix.
type glVariant struct {
	name   string
	market string // banexg market type
	syms   []string
	dirt   string
	lever  float64
	golden string // prefix of biz/trader/testdata/bt_baseline files ("" = the linear baseline files)
}

var glVariants = []glVariant{
	{name: "spot", market: banexg.MarketSpot, dirt: "long", lever: 1, golden: "spot.",
		syms: []string{"BTC/USDT", "ETH/USDT", "SOL/USDT", "XRP/USDT", "DOGE/USDT", "LINK/USDT"}},
	{name: "linear", market: banexg.MarketLinear, lever: 5, golden: "",
		syms: []string{"BTC/USDT:USDT", "ETH/USDT:USDT", "SOL/USDT:USDT", "XRP/USDT:USDT", "DOGE/USDT:USDT", "LINK/USDT:USDT"}},
}

// glMarketOf is the market table entry of a golden symbol: tick and lot 0.0001, 5 bp taker / 2 bp maker.
func glMarketOf(symbol, marketType string) *banexg.Market {
	base, quote, settle, _ := core.SplitSymbol(symbol)
	contract := marketType != banexg.MarketSpot
	m := &banexg.Market{ID: strings.NewReplacer("/", "", ":", "").Replace(symbol), Symbol: symbol, Base: base, Quote: quote,
		Type: marketType, Spot: !contract, Contract: contract, Linear: marketType == banexg.MarketLinear,
		Swap: contract, Active: true, ContractSize: 1, Taker: 0.0005, Maker: 0.0002, Product: base, Created: 1567965300000,
		Precision: &banexg.Precision{Amount: 0.0001, Price: 0.0001, ModeAmount: banexg.PrecModeTickSize, ModePrice: banexg.PrecModeTickSize},
		Limits: banexg.MarketLimits{Amount: banexg.LimitRange{Min: 0.0001, Max: 100_000_000}, Cost: banexg.LimitRange{Min: 1, Max: 100_000_000},
			Leverage: banexg.LimitRange{Min: 1, Max: 20}}}
	if contract {
		m.Settle = settle
	}
	return m
}

func glReadGolden(t *testing.T, name string) string {
	t.Helper()
	path := filepath.Join("..", "biz", "trader", "testdata", "bt_baseline", name)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("golden %s: %v", name, err)
	}
	if strings.HasSuffix(name, ".gz") {
		zr, zerr := gzip.NewReader(bytes.NewReader(raw))
		if zerr != nil {
			t.Fatal(zerr)
		}
		if raw, err = io.ReadAll(zr); err != nil {
			t.Fatal(err)
		}
	}
	return string(raw)
}

func TestE2ECryptoGolden(t *testing.T) {
	glRegisterStrategies()
	for _, v := range glVariants {
		v := v
		t.Run(v.name, func(t *testing.T) {
			old := glSyms
			glSyms = v.syms
			defer func() { glSyms = old }()
			bars := glGenBars()
			perSym := make([][]e2eBar, len(glSyms))
			for _, b := range bars {
				perSym[b.sym] = append(perSym[b.sym], e2eBar{MS: b.ms - 0, O: b.o, H: b.h, L: b.l, C: b.c, V: 100_000})
			}
			// the warm-up bars precede the first bar of the window
			e2eRun(t, "crypto_golden_"+v.name, func(env *e2eEnv) *e2eSetup {
				markets := make([]*banexg.Market, len(glSyms))
				for i, s := range glSyms {
					markets[i] = glMarketOf(s, v.market)
				}
				venue := env.Venue("binance", v.market, markets...)
				inss := env.Seed(venue)
				for i, s := range glSyms {
					env.InsertBars(inss[s], glTF, perSym[i])
				}
				var policies strings.Builder
				for _, name := range []string{"bl:ma_cross", "bl:pullback", "bl:breakout", "bl:scalp"} {
					fmt.Fprintf(&policies, "  - name: %s\n", name)
					if v.dirt != "" {
						fmt.Fprintf(&policies, "    dirt: %s\n", v.dirt)
					}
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
%s`, v.market, v.lever, v.lever, glTF, strings.Join(glSyms, ", "), policies.String())
				return &e2eSetup{Config: cfg, TimeStart: "2024-01-01T00:00:00Z", TimeEnd: "2024-02-11T16:40:00Z",
					Checks: func(t *testing.T, res *e2eResult) { glCheck(t, v, res) }}
			})
		})
	}
}

var (
	glIDPrefix = regexp.MustCompile(`^#\d+ `)
	glFunding  = regexp.MustCompile(`funding=([-0-9.e+]+) funding_mode=("[^"]*")`)
)

// glCore is the comparable part of a dumped order: the order id differs (orders of several symbols due on the
// same bar are numbered in the order the batch visits them) and the ledger JSON is a map after the gob round
// trip, so both are left out; the funding charge of the info stays.
func glCore(line string) string {
	line = glIDPrefix.ReplaceAllString(line, "")
	head, info, _ := strings.Cut(line, " info={")
	if m := glFunding.FindStringSubmatch(info); m != nil {
		head += " funding=" + m[1] + " funding_mode=" + m[2]
	}
	return head
}

func glSortKey(line string) string {
	f := strings.Fields(line)
	if len(f) > 11 {
		// symbol, strategy, enterAt, exitAt, init, cost
		return strings.Join([]string{f[0], f[2], f[7], f[8], f[9], f[10]}, " ")
	}
	return line
}

// glCheck compares the orders and the final balance of a run with the golden files.
func glCheck(t *testing.T, v glVariant, res *e2eResult) {
	t.Helper()
	golden := glReadGolden(t, v.golden+"orders.golden.gz")
	var got strings.Builder
	for _, od := range res.Orders {
		glDumpOrder(&got, od)
	}
	prep := func(text string) []string {
		var lines []string
		for _, l := range strings.Split(strings.TrimRight(text, "\n"), "\n") {
			lines = append(lines, glCore(l))
		}
		sort.SliceStable(lines, func(a, b int) bool { return glSortKey(lines[a]) < glSortKey(lines[b]) })
		return lines
	}
	want, have := prep(golden), prep(got.String())
	diffs := 0
	for i := 0; i < len(want) || i < len(have); i++ {
		var w, g string
		if i < len(want) {
			w = want[i]
		}
		if i < len(have) {
			g = have[i]
		}
		if !glSameLine(g, w) {
			diffs++
			if diffs <= 5 {
				t.Errorf("order %d differs\n want: %s\n  got: %s", i+1, w, g)
			}
		}
	}
	t.Logf("%s: %d orders, %d golden orders, %d differing, finBalance=%v totFee=%v totProfit=%v", v.name, len(have), len(want), diffs,
		res.Detail["finBalance"], res.Detail["totFee"], res.Detail["totProfit"])
	if diffs > 0 {
		t.Fatalf("%s: %d orders differ from the golden", v.name, diffs)
	}
	summary := glReadGolden(t, v.golden+"summary.golden")
	if m := regexp.MustCompile(`cash USDT free=([0-9.e+-]+)`).FindStringSubmatch(summary); m != nil {
		wantCash, _ := strconv.ParseFloat(m[1], 64)
		e2eCents(t, "final balance vs golden cash", res.Num("finBalance"), wantCash)
	}
}

var _ = []any{json.Marshal, math.Abs, sync.Once{}, config.DefAcc, ta.SMA, ormo.InOutStatusFullEnter}
