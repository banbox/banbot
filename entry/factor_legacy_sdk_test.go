package entry

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/banbox/banbot/biz"
	ords "github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/venue"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/runtime"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
)

func TestFactorLegacySDKDelayedQuotesAllowFreshEntryAndExplicitExit(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	i := ledger.Instrument{ID: "BTC/USD", Version: "v1", Valuation: "linear_perpetual", SettlementCurrency: "USD", QuantityStep: dnum.RequireFromString("0.1"), ContractSize: dnum.NewFromInt(1), PriceTick: dnum.NewFromInt(1), MoneyScale: 3}
	key := ledger.AccountKey{VenueSessionIdentity: dir, Account: "default", SettlementDomain: "USD"}
	ex := &legacyEntryExchange{liveEntryExchange: liveEntryExchange{trades: make(chan *banexg.MyTrade)}, positions: map[string]float64{}, orders: map[string]*banexg.Order{}, prices: map[string]float64{i.ID: 100}, books: map[string]int{}, cash: 1000, quoteDelay: 3 * time.Millisecond}
	adapter, err := venue.NewBanexgAdapter(ctx, ex, venue.BanexgAdapterConfig{Account: key, Instruments: []venue.BanexgInstrument{{Symbol: i.ID, Instrument: i}}, Transport: &liveEntryTransport{key: key}})
	if err != nil {
		t.Fatal(err)
	}
	risk := ledger.PortfolioRisk{MarginRate: dnum.RequireFromString("0.1"), MaxAccountMargin: dnum.NewFromInt(1000), MaxVirtualGross: dnum.NewFromInt(1000), StrategyGrossLimits: map[ledger.StrategyID]dnum.Dec{"ts": dnum.NewFromInt(1000)}}
	bridge := &biz.SharedOrderBridgeConfig{Version: "v1", Instruments: map[string]ledger.Instrument{i.ID: i}, Strategies: map[string]biz.SharedStrategyBinding{"legacy": {ID: "ts", StakeNAVFraction: dnum.RequireFromString("0.1"), MaxNotional: dnum.NewFromInt(1000)}}, Risk: risk, IntentTTLMS: 1000, QuoteContext: func(ctx context.Context, id string, _ int64) (ledger.VisibleQuote, error) {
		return adapter.Observe(ctx, id)
	}}
	p := runtime.NewProcess()
	defer p.Close()
	// Live composition: TSOrderMgr over an in-process Hub port onto the account.
	options := account.SharedExecutionOptions{StorePath: filepath.Join(dir, "ledger.db"), SenderLeaseDir: filepath.Join(dir, "leases"), Adapter: adapter, AuthoritativeSnapshot: true}
	borrow, err := p.BorrowAccount(key, options)
	if err != nil {
		t.Fatal(err)
	}
	defer borrow.Release()
	embedded, err := hub.NewEmbeddedHub(ctx, "prod", borrow.Service(), 20*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := embedded.Close(); err != nil {
			t.Error(err)
		}
	}()
	hubBridge := &biz.HubOrderBridgeConfig{Client: embedded.Port(), Account: key, Bridge: *bridge, WriterID: "ts-local-test", StatePath: filepath.Join(dir, "robot", "ts-local.json"), LocalAccount: true, SyncSend: true}
	rt, err := p.NewRuntime(runtime.Options{Mode: core.RunModeLive, Env: core.RunEnvProd, AccountOwnerKey: &key, SharedExecution: &options, SharedMarketData: true, HubOrderBridge: hubBridge})
	if err != nil {
		t.Fatal(err)
	}
	account := rt.SharedExecution()
	now := time.Now().UnixMilli()
	for _, event := range []ledger.CashEvent{{ID: "deposit", Kind: ledger.ExternalCashChange, AccountDelta: dnum.NewFromInt(1000), Postings: []ledger.CashPosting{{Amount: dnum.NewFromInt(1000)}}, AtMS: now}, {ID: "capital", Kind: ledger.CapitalTransfer, Postings: []ledger.CashPosting{{Amount: dnum.NewFromInt(-1000)}, {Strategy: "ts", Amount: dnum.NewFromInt(1000)}}, AtMS: now}} {
		if err := account.CashEvent(event); err != nil {
			t.Fatal(err)
		}
	}
	if err := account.Reconcile("sdk-startup", now); err != nil {
		t.Fatal(err)
	}
	ords.InitBridgeOrderMgr(rt.BizDeps(), nil)
	manager := biz.GetOdMgr(rt.Trading, "default")
	// The Hub order manager polls and journals into dir/robot until it is cleaned up; stop it before the
	// deferred hub and account shutdown and long before t.TempDir is removed.
	defer manager.CleanUp()
	symbol := &orm.Instrument{ID: 1, Symbol: i.ID}
	od, orderErr := manager.EnterOrder(symbol, "ws", &strat.EnterReq{StratName: "legacy", Tag: "fresh", Amount: 1})
	if orderErr != nil {
		t.Fatal(orderErr)
	}
	if err := account.RecoverPersisted(ctx); err != nil {
		t.Fatal(err)
	}
	if err := account.Reconcile("sdk-entry", time.Now().UnixMilli()); err != nil {
		t.Fatal(err)
	}
	if _, err := manager.ExitOpenOrders(i.ID, &strat.ExitReq{StratName: "legacy", Tag: "explicit", OrderID: od.ID}); err != nil {
		t.Fatal(err)
	}
	if err := account.RecoverPersisted(ctx); err != nil {
		t.Fatal(err)
	}
	snapshot, err := account.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.Lots) != 0 || len(ex.orders) != 2 || ex.positions[i.ID] != 0 {
		t.Fatal("SDK fresh TS entry/explicit exit did not settle", snapshot.Lots, len(ex.orders), ex.positions)
	}
}
