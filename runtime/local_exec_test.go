package runtime

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

type legacyRuntimeExchange struct {
	banexg.Venue
	calls int
}

func (*legacyRuntimeExchange) Info() *banexg.ExgInfo {
	return &banexg.ExgInfo{ID: "legacytest", MarketType: banexg.MarketLinear}
}
func (*legacyRuntimeExchange) GetCurMarkets() banexg.MarketMap { return nil }
func (e *legacyRuntimeExchange) CreateOrder(_, _, _ string, _, _ float64, _ map[string]any) (*banexg.Order, *errs.Error) {
	e.calls++
	return &banexg.Order{ID: "ack"}, nil
}

func legacyRuntimeOptions(t *testing.T, raw *legacyRuntimeExchange) Options {
	t.Helper()
	dir := t.TempDir()
	return Options{Config: &config.Config{Env: core.RunEnvProd, Markets: config.SingleMarket("legacytest_linear", "legacytest", banexg.MarketLinear), Accounts: map[string]*config.AccountConfig{"trade": {}}, BaseCurrency: "USDT"}, Mode: core.RunModeLive, Markets: exgmarket.MarketsOf(raw), LegacyExecution: &LegacyExecutionOptions{VenueSessionIdentity: "legacytest:prod", SenderLeaseDir: filepath.Join(dir, "leases")}}
}
func legacyTradeVenue(t *testing.T, rt *Runtime) banexg.Venue {
	t.Helper()
	venue, err := rt.Markets.First().TradeExchange()
	if err != nil {
		t.Fatal(err)
	}
	return venue
}

func TestLegacyRuntimeSharesPhysicalSenderAndRetainsSibling(t *testing.T) {
	raw := &legacyRuntimeExchange{}
	opts := legacyRuntimeOptions(t, raw)
	p := NewProcess()
	defer p.Close()
	one, err := p.NewRuntime(opts)
	if err != nil {
		t.Fatal(err)
	}
	two, err := p.NewRuntime(opts)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.legacySenders) != 1 {
		t.Fatal("same physical account opened duplicate senders")
	}
	changed := opts
	changed.Markets = exgmarket.MarketsOf(&legacyRuntimeExchange{})
	if _, err := p.NewRuntime(changed); err == nil {
		t.Fatal("physical sender rebound to another SDK")
	}
	one.Close()
	one.Join()
	// each runtime trades through its own fenced view of the shared session; the caller's markets stay raw
	oneVenue, twoVenue := legacyTradeVenue(t, one), legacyTradeVenue(t, two)
	if oneVenue == twoVenue || oneVenue == banexg.Venue(raw) || opts.Markets.First().Trade.Exchange() != banexg.Venue(raw) {
		t.Fatal("legacy runtimes do not hold their own sender fence over the shared session")
	}
	if refs := two.Core.MarketRefs(); len(refs) != 1 || refs[0].TradeVenue != "legacytest" || refs[0].Label != "legacytest_linear" {
		t.Fatalf("fenced market identity = %+v", refs)
	}
	if two.Symbols.Markets() != two.Markets || two.BizDeps().Markets != two.Markets {
		t.Fatal("catalog or deps do not use the fenced markets")
	}
	if _, err := exgvenue.Require[banexg.OrderTrader](twoVenue); err != nil {
		t.Fatal(err)
	}
	if _, err := twoVenue.(banexg.OrderTrader).CreateOrder("BTC", "market", "buy", 1, 0, nil); err != nil {
		t.Fatal("borrower close stopped sibling", err)
	}
	if _, err := oneVenue.(banexg.OrderTrader).CreateOrder("BTC", "market", "buy", 1, 0, nil); err == nil {
		t.Fatal("closed facade mutated venue")
	}
	key := ledger.AccountKey{VenueSessionIdentity: opts.LegacyExecution.VenueSessionIdentity, Account: "trade", SettlementDomain: "USD"}
	if _, err := p.BorrowAccount(key, account.SharedExecutionOptions{StorePath: filepath.Join(t.TempDir(), "shared.db"), SenderLeaseDir: opts.LegacyExecution.SenderLeaseDir, Adapter: &sharedTestAdapter{}, AuthoritativeSnapshot: true}); err == nil {
		t.Fatal("same process admitted shared sender in another settlement")
	}
	if raw.calls != 1 {
		t.Fatal("unexpected SDK writes", raw.calls)
	}
}

func TestLegacyBindingFailedConstructionReleasesOnlyUnestablishedServices(t *testing.T) {
	raw := &legacyRuntimeExchange{}
	opts := legacyRuntimeOptions(t, raw)
	p := NewProcess()
	defer p.Close()
	state, stateErr := core.NewState(context.Background())
	if stateErr != nil {
		t.Fatal(stateErr)
	}
	defer state.Close()
	state.SetEnv(core.EnvProd)
	rt := &Runtime{Env: &rtenv.Env{Core: state, Config: config.NewSpec(opts.Config)}, Accounts: rtenv.NewAccountBook(opts.Config.Accounts), defaultAccount: "trade"}
	_, finishOne, err := p.bindLegacyExchange(rt, raw, *opts.LegacyExecution)
	if err != nil {
		t.Fatal(err)
	}
	_, finishTwo, err := p.bindLegacyExchange(rt, raw, *opts.LegacyExecution)
	if err != nil {
		t.Fatal(err)
	}
	finishOne(false)
	if len(p.legacySenders) != 1 {
		t.Fatal("failed constructor stole concurrent constructor's lease")
	}
	finishTwo(false)
	if len(p.legacySenders) != 0 {
		t.Fatal("failed constructors leaked services")
	}
	key := ledger.AccountKey{VenueSessionIdentity: opts.LegacyExecution.VenueSessionIdentity, Account: "trade", SettlementDomain: "USDT"}
	store, err := store.OpenStoreWithLeaseDir(filepath.Join(t.TempDir(), "rollback.db"), key, opts.LegacyExecution.SenderLeaseDir)
	if err != nil {
		t.Fatal("failed constructor retained lease", err)
	}
	store.Close()
	_, finishOne, err = p.bindLegacyExchange(rt, raw, *opts.LegacyExecution)
	if err != nil {
		t.Fatal(err)
	}
	_, finishTwo, err = p.bindLegacyExchange(rt, raw, *opts.LegacyExecution)
	if err != nil {
		t.Fatal(err)
	}
	finishOne(true)
	finishTwo(false)
	if len(p.legacySenders) != 1 {
		t.Fatal("failed sibling dropped committed process service")
	}
}

func (e *legacyRuntimeExchange) CancelOrder(id, symbol string, _ map[string]any) (*banexg.Order, *errs.Error) {
	return &banexg.Order{ID: id, Symbol: symbol}, nil
}
