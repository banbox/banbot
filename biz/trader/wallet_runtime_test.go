package trader

import (
	"math"
	"testing"

	"github.com/banbox/banbot/biz"
	accountpkg "github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/rule"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

type walletRuntimeExchangeStub struct {
	banexg.BanExchange
	calls        int
	cost         float64
	watchCalls   int
	watchAccount string
	watchOut     chan *banexg.Balances
}

// runtimeLedgerWallet is a dry-run wallet (live mode, no venue account) bound to its own prices and catalog
// and funded with amounts: its money is an account ledger.
func runtimeLedgerWallet(t *testing.T, prices *marketstate.PriceState, cfg *config.Config, exchange banexg.BanExchange, amounts map[string]float64, instruments ...*orm.Instrument) *accountpkg.VenueBalances {
	t.Helper()
	state, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(state.Close)
	state.SetMode(core.ModeLive)
	state.SetEnv(core.EnvDryRun)
	symbols := ormCatalog.NewCatalogForVenue("binance")
	for _, ins := range instruments {
		if cErr := symbols.CacheChecked(ins); cErr != nil {
			t.Fatal(cErr)
		}
	}
	clock := btime.NewClockState(true, nil)
	clock.SetTimeMS(10_000)
	deps := &biz.RuntimeDeps{
		Env:    &rtenv.Env{Core: state, Clock: clock, Config: config.NewSpec(cfg), Symbols: symbols},
		Market: &marketstate.MarketState{Prices: prices}}
	if exchange != nil {
		deps.Markets = exgmarket.MarketsOf(exchange)
	}
	wallet := accountpkg.NewVenueBalances("default")
	biz.BindWalletOf(wallet, deps)
	wallet.SetWallets(amounts)
	return wallet
}

func TestRuntimeWalletValuationUsesOwnPrices(t *testing.T) {
	makeWallet := func(price float64) *accountpkg.VenueBalances {
		prices := marketstate.NewPriceState()
		btc := ledgerInsForTest(1, "BTC/USDT", orm.KindSpot)
		prices.SetBarPriceAt(10_000, btc, price)
		return runtimeLedgerWallet(t, prices, &config.Config{BaseCurrency: "USDT"}, nil, map[string]float64{"BTC": 3}, btc)
	}
	first, second := makeWallet(100), makeWallet(200)
	if first.TotalLegal(nil, false) != 300 || second.TotalLegal(nil, false) != 600 {
		t.Fatal("wallet totals do not use runtime prices")
	}
	if first.FiatValue(false) != 300 || second.FiatValue(false) != 600 {
		t.Fatal("fiat valuation does not use runtime prices")
	}
	// converting 200 of the base currency into the coin
	for name, c := range map[string]struct {
		wallet *accountpkg.VenueBalances
		want   float64
	}{"first": {first, 2}, "second": {second, 1}} {
		rate, ok := c.wallet.Ledger().Rate("USDT", "BTC")
		if !ok || math.Abs(rate*200-c.want) > 1e-12 {
			t.Fatalf("%s: 200 USDT = %v BTC (known %v), want %v: wallet conversion does not use runtime prices", name, rate*200, ok, c.want)
		}
	}
}

func (s *walletRuntimeExchangeStub) CalcMaintMargin(_ string, cost float64) (float64, *errs.Error) {
	s.calls++
	s.cost = cost
	return 0, nil
}

func (s *walletRuntimeExchangeStub) WatchBalance(params map[string]interface{}) (chan *banexg.Balances, *errs.Error) {
	s.watchCalls++
	s.watchAccount, _ = params[banexg.ParamAccount].(string)
	return s.watchOut, nil
}

// The margin requirement of a simulated position comes from the instrument's rule set at the price the
// wallet's runtime holds; the venue is not asked for it.
func TestRuntimeWalletMarginUsesBoundPriceAndRuleSet(t *testing.T) {
	const symbol = "RUNTIME/USDT:USDT"
	prices := marketstate.NewPriceState()
	exchange := &walletRuntimeExchangeStub{}
	ins := ledgerInsForTest(1, symbol, orm.KindPerp)
	wallets := runtimeLedgerWallet(t, prices, &config.Config{BaseCurrency: "USDT", MarginAddRate: 0.5}, exchange,
		map[string]float64{"USDT": 1000}, ins)
	ledger := wallets.Ledger()
	li, err := ledger.Instrument(ins.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = ledger.FillEntry(li, "open", true, int64(math.Round(1/li.Step)), 20, 1, false, 10_000); err != nil {
		t.Fatal(err)
	}
	prices.SetBarPriceAt(10_000, ins, 10)
	ledger.Ver++ // the price changed outside the order manager's bar feed
	value, err := wallets.Value()
	if err != nil || !value.Available {
		t.Fatalf("value = %+v, err %v", value, err)
	}
	wantMaint := li.Rules.MaintMargin(rule.Buy, 10, 1)
	if !(wantMaint > 0) || math.Abs(value.MaintMargin.InexactFloat64()-wantMaint) > 1e-12 {
		t.Fatalf("maintenance margin = %s, want the rule set's %v on the 10 notional at the bound price", value.MaintMargin, wantMaint)
	}
	if got := value.Equity.InexactFloat64(); got != 990 {
		t.Fatalf("equity = %v, want 1000 - (20 - 10)", got)
	}
	balance := ledger.Balances()["USDT"]
	if balance.Margin != 10 || balance.Unrealized != -10 || balance.Free != 990 {
		t.Fatalf("balance = %+v, want margin 10 at the bound price, -10 open profit, 990 free", balance)
	}
	if due, valued := wallets.LiquidationDue(); due || !valued {
		t.Fatalf("liquidation due=%v valued=%v", due, valued)
	}
	if exchange.calls != 0 {
		t.Fatalf("the venue was asked for the maintenance margin %d times", exchange.calls)
	}
}

// A simulated account needs a base currency to have a ledger, and the ledger needs the runtime's instrument
// catalog to register an instrument: both are reported instead of assumed.
func TestRuntimeLedgerRequiresBaseCurrencyAndCatalog(t *testing.T) {
	state, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(state.Close)
	state.SetMode(core.ModeLive)
	state.SetEnv(core.EnvDryRun)
	noBase := accountpkg.NewVenueBalances("default")
	biz.BindWalletOf(noBase, &biz.RuntimeDeps{
		Env: &rtenv.Env{Core: state, Config: config.NewSpec(&config.Config{})},
	})
	noBase.SetWallets(map[string]float64{"USDT": 1000, "BTC": 1})
	if _, lErr := noBase.EnsureLedger(); lErr == nil || noBase.Ledger() != nil {
		t.Fatalf("a multi-currency wallet without base_currency got a ledger: %v", lErr)
	}
	if _, vErr := noBase.Value(); vErr == nil {
		t.Fatal("a wallet without a ledger returned a ledger value")
	}

	noCatalog := accountpkg.NewVenueBalances("default")
	biz.BindWalletOf(noCatalog, &biz.RuntimeDeps{
		Env: &rtenv.Env{Core: state, Config: config.NewSpec(&config.Config{BaseCurrency: "USDT"})},
	})
	noCatalog.SetWallets(map[string]float64{"USDT": 1000})
	if noCatalog.Ledger() == nil {
		t.Fatal("a funded simulated wallet has no ledger")
	}
	if _, iErr := noCatalog.Ledger().Instrument(1); iErr == nil {
		t.Fatal("an instrument was registered without a catalog")
	}

	// a real account's money is the venue's: it never gets a simulated ledger
	state.SetEnv(core.EnvProd)
	realAcc := accountpkg.NewVenueBalances("default")
	biz.BindWalletOf(realAcc, &biz.RuntimeDeps{
		Env: &rtenv.Env{Core: state, Config: config.NewSpec(&config.Config{BaseCurrency: "USDT"})},
	})
	realAcc.SetWallets(map[string]float64{"USDT": 1000})
	if _, lErr := realAcc.EnsureLedger(); lErr == nil || realAcc.Ledger() != nil {
		t.Fatalf("a real account got a simulated ledger: %v", lErr)
	}
	if got := realAcc.TotalLegal(nil, false); got != 1000 {
		t.Fatalf("real account shown balance = %v, want 1000", got)
	}
}

func TestRuntimeOrderMgrKeepsExplicitWalletAccount(t *testing.T) {
	oldEnvReal := testEnvReal
	const account = "runtime-wallet-account"
	testEnvReal = false
	t.Cleanup(func() {
		testEnvReal = oldEnvReal
	})

	mgr := &orders.SimBroker{EntryGate: orders.EntryGate{Account: account}}
	mgr.BindRuntimeDeps(&biz.RuntimeDeps{
		Env: &rtenv.Env{Core: &core.State{}},
	})
	if mgr.Wallet == nil {
		t.Fatal("runtime manager did not bind a wallet")
	}
	if mgr.Wallet.Account != account {
		t.Fatalf("runtime wallet account = %q, want %q", mgr.Wallet.Account, account)
	}
}

// The liquidation decision reads the wallet's own runtime (its prices and rule sets) and leaves the account
// as it is: the wallet never resets itself.
func TestRuntimeWalletLiquidationUsesBoundCoreAndConfig(t *testing.T) {
	const symbol = "RUNTIME/USDT:USDT"
	prices := marketstate.NewPriceState()
	ins := ledgerInsForTest(1, symbol, orm.KindPerp)
	wallets := runtimeLedgerWallet(t, prices, &config.Config{BaseCurrency: "USDT", ChargeOnBomb: false}, nil,
		map[string]float64{"USDT": 100}, ins)
	ledger := wallets.Ledger()
	li, err := ledger.Instrument(ins.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = ledger.FillEntry(li, "open", true, int64(math.Round(5/li.Step)), 100, 10, false, 10_000); err != nil {
		t.Fatal(err)
	}
	prices.SetBarPriceAt(10_000, ins, 100)
	ledger.Ver++
	if due, valued := wallets.LiquidationDue(); due || !valued {
		t.Fatalf("at the entry price: due=%v valued=%v", due, valued)
	}
	prices.SetBarPriceAt(10_000, ins, 80)
	ledger.Ver++
	if due, valued := wallets.LiquidationDue(); !due || !valued {
		t.Fatalf("after losing the whole account: due=%v valued=%v, want liquidation", due, valued)
	}
	item := wallets.Get("USDT")
	if math.Abs(item.Total(false)-100) > 1e-9 || math.Abs(item.Total(true)) > 1e-9 || math.Abs(item.UnrealizedPOL+100) > 1e-9 || len(item.Frozens) != 1 {
		t.Fatalf("liquidation check reset the wallet: total=%v with upol=%v frozen=%v", item.Total(false), item.Total(true), item.Frozens)
	}
	if pos := ledger.Exposure(ins.ID); pos.Long != 5 {
		t.Fatalf("liquidation check changed the position: %+v", pos)
	}
}
