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

type fencedRuntimeExchange struct {
	banexg.Venue
	calls int
}

func (*fencedRuntimeExchange) Info() *banexg.ExgInfo {
	return &banexg.ExgInfo{ID: "fencedtest", MarketType: banexg.MarketLinear}
}
func (*fencedRuntimeExchange) GetCurMarkets() banexg.MarketMap { return nil }
func (e *fencedRuntimeExchange) CreateOrder(_, _, _ string, _, _ float64, _ map[string]any) (*banexg.Order, *errs.Error) {
	e.calls++
	return &banexg.Order{ID: "ack"}, nil
}

func fencedRuntimeOptions(t *testing.T, raw *fencedRuntimeExchange) Options {
	t.Helper()
	dir := t.TempDir()
	return Options{Config: &config.Config{Env: core.RunEnvProd, Markets: config.SingleMarket("fencedtest_linear", "fencedtest", banexg.MarketLinear), Accounts: map[string]*config.AccountConfig{"trade": {}}, BaseCurrency: "USDT"}, Mode: core.RunModeLive, Markets: exgmarket.MarketsOf(raw), FencedExecution: &FencedExecutionOptions{VenueSessionIdentity: "fencedtest:prod", SenderLeaseDir: filepath.Join(dir, "leases")}}
}
func fencedTradeVenue(t *testing.T, rt *Runtime) banexg.Venue {
	t.Helper()
	venue, err := rt.Markets.First().TradeExchange()
	if err != nil {
		t.Fatal(err)
	}
	return venue
}

func TestFencedRuntimeSharesPhysicalSenderAndRetainsSibling(t *testing.T) {
	raw := &fencedRuntimeExchange{}
	opts := fencedRuntimeOptions(t, raw)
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
	if len(p.fencedSenders) != 1 {
		t.Fatal("same physical account opened duplicate senders")
	}
	changed := opts
	changed.Markets = exgmarket.MarketsOf(&fencedRuntimeExchange{})
	if _, err := p.NewRuntime(changed); err == nil {
		t.Fatal("physical sender rebound to another SDK")
	}
	one.Close()
	one.Join()
	// each runtime trades through its own fenced view of the shared session; the caller's markets stay raw
	oneVenue, twoVenue := fencedTradeVenue(t, one), fencedTradeVenue(t, two)
	if oneVenue == twoVenue || oneVenue == banexg.Venue(raw) || opts.Markets.First().Trade.Exchange() != banexg.Venue(raw) {
		t.Fatal("fenced runtimes do not hold their own sender fence over the shared session")
	}
	if refs := two.Core.MarketRefs(); len(refs) != 1 || refs[0].TradeVenue != "fencedtest" || refs[0].Label != "fencedtest_linear" {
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
	key := ledger.AccountKey{VenueSessionIdentity: opts.FencedExecution.VenueSessionIdentity, Account: "trade", SettlementDomain: "USD"}
	if _, err := p.BorrowAccount(key, account.SharedExecutionOptions{StorePath: filepath.Join(t.TempDir(), "shared.db"), SenderLeaseDir: opts.FencedExecution.SenderLeaseDir, Adapter: &sharedTestAdapter{}, AuthoritativeSnapshot: true}); err == nil {
		t.Fatal("same process admitted shared sender in another settlement")
	}
	if raw.calls != 1 {
		t.Fatal("unexpected SDK writes", raw.calls)
	}
}

func TestFencedBindingFailedConstructionReleasesOnlyUnestablishedServices(t *testing.T) {
	raw := &fencedRuntimeExchange{}
	opts := fencedRuntimeOptions(t, raw)
	p := NewProcess()
	defer p.Close()
	state, stateErr := core.NewState(context.Background())
	if stateErr != nil {
		t.Fatal(stateErr)
	}
	defer state.Close()
	state.SetEnv(core.EnvProd)
	rt := &Runtime{Env: &rtenv.Env{Core: state, Config: config.NewSpec(opts.Config)}, Accounts: rtenv.NewAccountBook(opts.Config.Accounts), defaultAccount: "trade"}
	_, finishOne, err := p.bindFencedExchange(rt, raw, *opts.FencedExecution)
	if err != nil {
		t.Fatal(err)
	}
	_, finishTwo, err := p.bindFencedExchange(rt, raw, *opts.FencedExecution)
	if err != nil {
		t.Fatal(err)
	}
	finishOne(false)
	if len(p.fencedSenders) != 1 {
		t.Fatal("failed constructor stole concurrent constructor's lease")
	}
	finishTwo(false)
	if len(p.fencedSenders) != 0 {
		t.Fatal("failed constructors leaked services")
	}
	key := ledger.AccountKey{VenueSessionIdentity: opts.FencedExecution.VenueSessionIdentity, Account: "trade", SettlementDomain: "USDT"}
	store, err := store.OpenStoreWithLeaseDir(filepath.Join(t.TempDir(), "rollback.db"), key, opts.FencedExecution.SenderLeaseDir)
	if err != nil {
		t.Fatal("failed constructor retained lease", err)
	}
	store.Close()
	_, finishOne, err = p.bindFencedExchange(rt, raw, *opts.FencedExecution)
	if err != nil {
		t.Fatal(err)
	}
	_, finishTwo, err = p.bindFencedExchange(rt, raw, *opts.FencedExecution)
	if err != nil {
		t.Fatal(err)
	}
	finishOne(true)
	finishTwo(false)
	if len(p.fencedSenders) != 1 {
		t.Fatal("failed sibling dropped committed process service")
	}
}

func (e *fencedRuntimeExchange) CancelOrder(id, symbol string, _ map[string]any) (*banexg.Order, *errs.Error) {
	return &banexg.Order{ID: id, Symbol: symbol}, nil
}
