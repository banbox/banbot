package trader

import (
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/biz"
	orderspkg "github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banexg"
	"github.com/sasha-s/go-deadlock"
)

// exactOpts parameterises the single-symbol exact replay; the zero value is the core-signals workload.
type exactOpts struct {
	configure func(*orderspkg.SimBroker) // attaches a signal hook to the local order manager before replay
	symbol    string
	tweakIns  func(*orm.Instrument) // instrument facts (grid, fees)
	tweakCfg  func(*config.Config)  // run configuration
	leverage  float64               // account leverage, 0 = 5
	policy    string                // strategy name
	bars      []blBar               // nil = the generated workload (first symbol, 600 bars)
}

// configure can attach a signal hook to the local order manager before replay.
func runCoreSignalsExact(t *testing.T, configure func(*orderspkg.SimBroker)) blResult {
	t.Helper()
	res, _, _ := runExactCore(t, exactOpts{configure: configure})
	return res
}

// runExactCore replays the bars and returns the text dumps, the orders and the wallet total (base currency)
// after the final close.
func runExactCore(t *testing.T, opts exactOpts) (blResult, []*ormo.InOutOrder, float64) {
	t.Helper()
	configure := opts.configure
	previous := deadlock.Opts.Disable
	deadlock.Opts.Disable = true
	defer func() { deadlock.Opts.Disable = previous }()

	blRegisterStrategies()
	symbol := "BTC/USDT:USDT"
	if opts.symbol != "" {
		symbol = opts.symbol
	}
	pairs := []string{symbol}
	coreState, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer coreState.Close()
	coreState.SetMode(core.ModeBacktest)
	coreState.SetMode(core.ModeBacktest)

	clock := btime.NewClockState(true, nil)
	clock.SetTimeMS(blStartMS - blWarmBars*blTFMS)
	if len(opts.bars) > 0 {
		clock.SetTimeMS(opts.bars[0].ms)
	}
	symbols := catalog.NewCatalogWithAllocatorForVenue(catalog.NewSIDAllocator(), "binance")
	// the instrument facts a venue sync would store: the grid and fee rates of the fake venue (newBLExchange)
	exs := ledgerInsForTest(1, symbol, orm.KindPerp)
	exs.Maker, exs.Taker = 0.0002, 0.0005
	if opts.tweakIns != nil {
		opts.tweakIns(exs)
	}
	if err := symbols.CacheChecked(exs); err != nil {
		t.Fatal(err)
	}
	coreState.SetPairs([]int32{exs.ID}, nil)
	policy := "bl:ma_cross"
	if opts.policy != "" {
		policy = opts.policy
	}
	lever := 5.0
	if opts.leverage > 0 {
		lever = opts.leverage
	}
	account := &config.AccountConfig{Leverage: lever, MaxOpenOrders: 60}
	runCfg := &config.Config{
		Name:          "core-signals-exact",
		BaseCurrency:  "USDT",
		Markets:       config.SingleMarket("crypto", "binance", banexg.MarketLinear),
		StakeAmount:   200,
		Leverage:      lever,
		OpenVolRate:   1,
		BTNetCost:     15,
		BTSlippageBps: 2,
		BTFundingApr:  10,
		MaxOpenOrders: 60,
		MaxSimulOpen:  60,
		WalletAmounts: map[string]float64{"USDT": 20_000},
		Accounts:      map[string]*config.AccountConfig{"default": account},
		RunTimeframes: []string{blTF},
		Pairs:         pairs,
		Policies:      []*config.RunPolicyConfig{{Name: policy}},
	}
	if opts.tweakCfg != nil {
		opts.tweakCfg(runCfg)
	}
	cfg := config.NewSpecWithDirs(runCfg, t.TempDir(), "")
	exchange := newBLExchange()
	if opts.symbol != "" {
		exchange = newBLExchangeFor([]string{symbol}, blMarketType())
	}
	deps := &biz.RuntimeDeps{
		Env: &rtenv.Env{Core: coreState, Clock: clock, Config: cfg, Symbols: symbols, Markets: marketsTyped(exchange, banexg.MarketLinear)},

		Market:     marketstate.NewMarketState(),
		Batch:      engine.NewBatchState(),
		Strategies: engine.NewState(),
		Orders:     ormo.NewOrderState(),
		Trading:    biz.NewTradingState(),

		Accounts: rtenv.NewAccountBook(map[string]*config.AccountConfig{"default": account}),

		DefaultAccount: "default",
	}
	if err := BindRuntimeDeps(deps); err != nil {
		t.Fatal(err)
	}
	deps.Orders.SetTask("default", &ormo.BotTask{ID: 1})
	wallets := biz.InitFakeWallets(deps)
	orderspkg.InitSimOrderMgr(deps, func(*ormo.InOutOrder, bool) {}, false)
	if configure != nil {
		manager, ok := biz.GetOdMgr(deps.Trading, "default").(*orderspkg.SimBroker)
		if !ok {
			t.Fatal("fixture requires a local order manager")
		}
		configure(manager)
	}
	scores := map[int32]map[string]float64{exs.ID: {blTF: 1}}
	if _, _, err := deps.Strategies.LoadJobs([]*orm.Instrument{exs}, scores, deps.Orders); err != nil {
		t.Fatal(err)
	}
	InitOdSubs(deps)
	trader, trErr := NewTrader(deps)
	if trErr != nil {
		t.Fatal(trErr)
	}

	openOrders := func() []*ormo.InOutOrder {
		openMap, lock := deps.Orders.GetOpenODs("default")
		lock.Lock()
		defer lock.Unlock()
		orders := make([]*ormo.InOutOrder, 0, len(openMap))
		for _, od := range openMap {
			orders = append(orders, od)
		}
		return orders
	}

	var equity strings.Builder
	const bars = 600
	feed := opts.bars
	if len(feed) == 0 {
		feed = blGenBars()
	}
	for _, bar := range feed {
		if len(opts.bars) == 0 && bar.ms >= blStartMS+bars*blTFMS {
			break
		}
		if bar.sym != 0 {
			continue
		}
		endMS := bar.ms + blTFMS
		trader.SetTimeMS(endMS)
		evt := orm.NewDataSeriesFromKline(exs, blTF, &banexg.Kline{
			Time: bar.ms, Open: bar.o, High: bar.h, Low: bar.l, Close: bar.c, Volume: 100_000, Quote: bar.c * 100_000,
		}, nil, true, true)
		evt.EndMS = endMS
		evt.IsWarmUp = bar.warm
		if err := trader.FeedDataSeries(evt); err != nil {
			t.Fatalf("feed %s@%d: %v", symbol, bar.ms, err)
		}
		if !bar.warm && (endMS-blStartMS)%(20*blTFMS) == 0 {
			open := openOrders()
			fmt.Fprintf(&equity, "%d equity=%s open=%d\n", endMS, blNum(wallets.EquityWithOrders(open)), len(open))
		}
	}
	if err := biz.CleanUpOdMgr(deps.Trading); err != nil {
		t.Fatal(err)
	}
	open := openOrders()
	fmt.Fprintf(&equity, "final equity=%s total=%s available=%s open=%d\n",
		blNum(wallets.EquityWithOrders(open)), blNum(wallets.TotalLegal(nil, true)), blNum(wallets.AvaLegal(nil)), len(open))

	orders := append(deps.Orders.HistoricalOrders(), open...)
	sort.Slice(orders, func(i, j int) bool { return orders[i].ID < orders[j].ID })
	var out strings.Builder
	for _, order := range orders {
		blDumpOrder(&out, order)
	}
	return blResult{orders: out.String(), equity: equity.String()}, orders, wallets.TotalLegal(nil, true)
}

// The hashes are those of the account-ledger model: the same 24 trades (entry/exit time, side, exit tag) as
// before it, with fills on the instrument's price grid, fees from its rule set, funding booked as cash apart
// from the exit fee (the approximate funding accrues on the 8h grid while held; the sums differ from one charge in the
// last float digit), and the order's ledger terms in its info. Final equity = 20000 + the orders' profits.
func TestCoreSignalsExactFixture(t *testing.T) {
	first := runCoreSignalsExact(t, nil)
	second := runCoreSignalsExact(t, nil)
	for _, stream := range []struct {
		name, first, second, wantHash string
	}{
		{"orders.txt", first.orders, second.orders, "31b699d979e62b2926c614b556089630aeb099d78c30478cc1a63d542cfba0c3"},
		{"equity.txt", first.equity, second.equity, "6c4b36ba4e206dd1552c1e66788d1c6713661a354abffcdf8821e35538e36a62"},
	} {
		if stream.first != stream.second {
			t.Errorf("%s changed between fixture runs", stream.name)
		}
		gotHash := fmt.Sprintf("%x", sha256.Sum256([]byte(stream.first)))
		if gotHash != stream.wantHash {
			t.Errorf("%s SHA-256 = %s, want %s", stream.name, gotHash, stream.wantHash)
		}
		t.Logf("%s lines=%d sha256=%s", stream.name, strings.Count(stream.first, "\n"), gotHash)
	}
	// Point this at an existing scratch directory to compare raw dumps with cmp.
	if dir := os.Getenv("BANBOT_CORE_SIGNALS_EXACT_DIR"); dir != "" {
		for name, body := range map[string]string{"orders.txt": first.orders, "equity.txt": first.equity} {
			if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
}
