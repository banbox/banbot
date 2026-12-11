package biz

import (
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/com"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"github.com/sasha-s/go-deadlock"
)

// configure can attach a signal hook to the local order manager before replay.
func runCoreSignalsExact(t *testing.T, configure func(*LocalOrderMgr)) blResult {
	t.Helper()
	previous := deadlock.Opts.Disable
	deadlock.Opts.Disable = true
	defer func() { deadlock.Opts.Disable = previous }()

	blRegisterStrategies()
	const symbol = "BTC/USDT:USDT"
	pairs := []string{symbol}
	coreState, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer coreState.Close()
	coreState.SetRunMode(core.RunModeBackTest)
	coreState.BackTestMode = true

	clock := btime.NewClockState(true, nil)
	clock.SetTimeMS(blStartMS - blWarmBars*blTFMS)
	symbols := orm.NewCatalogWithAllocatorForVenue(orm.NewSIDAllocator(), "binance")
	// the instrument facts a venue sync would store: the grid and fee rates of the fake venue (newBLExchange)
	exs := ledgerInsForTest(1, symbol, orm.KindPerp)
	exs.Maker, exs.Taker = 0.0002, 0.0005
	if err := symbols.CacheChecked(exs); err != nil {
		t.Fatal(err)
	}
	coreState.SetPairs([]int32{exs.ID}, nil)
	account := &config.AccountConfig{Leverage: 5, MaxOpenOrders: 60}
	cfg := config.NewSnapshotWithDirs(&config.Config{
		Name:          "core-signals-exact",
		BaseCurrency:  "USDT",
		Markets:       config.SingleMarket("crypto", "binance", banexg.MarketLinear),
		StakeAmount:   200,
		Leverage:      5,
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
		RunPolicy:     []*config.RunPolicyConfig{{Name: "bl:ma_cross"}},
	}, t.TempDir(), "")
	exchange := newBLExchange()
	deps := RuntimeDeps{
		Core:           coreState,
		Clock:          clock,
		Market:         com.NewMarketState(),
		Batch:          strat.NewBatchState(),
		Strategies:     strat.NewState(),
		Orders:         ormo.NewOrderState(),
		Trading:        NewTradingState(),
		Config:         cfg,
		Accounts:       map[string]*config.AccountConfig{"default": account},
		AccountsMu:     &sync.RWMutex{},
		Symbols:        symbols,
		Markets:        marketsTyped(exchange, banexg.MarketLinear),
		DefaultAccount: "default",
	}
	if err := BindRuntimeDeps(deps); err != nil {
		t.Fatal(err)
	}
	deps.Orders.SetTask("default", &ormo.BotTask{ID: 1})
	wallets := InitFakeWalletsWithRuntimeDeps(deps)
	InitLocalOrderMgrWithRuntimeDeps(deps, func(*ormo.InOutOrder, bool) {}, false)
	if configure != nil {
		manager, ok := GetOdMgrWithState(deps.Trading, "default").(*LocalOrderMgr)
		if !ok {
			t.Fatal("fixture requires a local order manager")
		}
		configure(manager)
	}
	scores := map[int32]map[string]float64{exs.ID: {blTF: 1}}
	if _, _, err := strat.LoadStratJobsWithState(deps.Strategies, coreState, symbols, []*orm.Instrument{exs}, scores, deps.Orders); err != nil {
		t.Fatal(err)
	}
	InitOdSubsWithRuntimeDeps(&deps)
	trader, trErr := NewTraderWithRuntimeDeps(deps)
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
	for _, bar := range blGenBars() {
		if bar.ms >= blStartMS+bars*blTFMS {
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
	if err := CleanUpOdMgrWithState(deps.Trading); err != nil {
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
	return blResult{orders: out.String(), equity: equity.String()}
}

// The hashes are those of the account-ledger model: the same 24 trades (entry/exit time, side, exit tag) as
// before it, with fills on the instrument's price grid, fees from its rule set, funding booked as cash apart
// from the exit fee, and the order's ledger terms in its info. Final equity = 20000 + the orders' profits.
func TestCoreSignalsExactFixture(t *testing.T) {
	first := runCoreSignalsExact(t, nil)
	second := runCoreSignalsExact(t, nil)
	for _, stream := range []struct {
		name, first, second, wantHash string
	}{
		{"orders.txt", first.orders, second.orders, "9167d06d5d012eecf6172d1dbd9c68a2826b0e291be75cc1baa8f9cb4d7178e8"},
		{"equity.txt", first.equity, second.equity, "3d2ebc0eb04102a71332642a06b2a63adfed7976b8e7eca022e43eca0ea8fb88"},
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
