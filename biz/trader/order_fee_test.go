package trader

import (
	"math"
	"testing"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// rateFeeExchange charges a fixed rate of the notional in the given currency.
type rateFeeExchange struct {
	banexg.BanExchange
	rate     float64
	currency string
	calls    int
}

func (e *rateFeeExchange) CalculateFee(_, _, _ string, amount, price float64, _ bool, _ map[string]interface{}) (*banexg.Fee, *errs.Error) {
	e.calls++
	cost := amount * price * e.rate
	return &banexg.Fee{Currency: e.currency, Cost: cost, QuoteCost: cost}, nil
}

// The fee of a simulated fill is charged by the instrument's rule set through the account ledger (taker rate
// for market orders, maker rate for limit orders, in the settlement currency), itemised on the order's ledger
// terms and taken from the account's cash. Neither the manager's venue nor the order state's is asked.
func TestOrderFeeComesFromRuleSetNotExchange(t *testing.T) {
	ins := ledgerInsForTest(1, "FEE/USDT", orm.KindSpot)
	ins.Taker, ins.Maker = 0.001, 0.0004
	rig := newLedgerRigForTest(t, nil, ins)
	managerExchange := &rateFeeExchange{rate: 0.05, currency: "MANAGER"}
	rig.mgr.Markets = marketsTyped(managerExchange, banexg.MarketSpot, "default")
	orderExchange := &rateFeeExchange{rate: 0.01, currency: "ORDER"}
	rig.deps.Orders.BindRuntime(rig.deps.Clock, rig.deps.Market.Prices, orderExchange, nil)

	taker := rig.Open(t, ins, 100, &strat.EnterReq{Tag: "taker", Amount: 2})
	maker := rig.Open(t, ins, 100, &strat.EnterReq{Tag: "maker", Amount: 2, Limit: 100})
	rig.deps.Clock.AdvanceMS(60_000)
	rig.close(t, ins, 100, taker, maker)

	// 2 x 100 = 200 notional: 0.2 at the taker rate, 0.08 at the maker rate
	for name, c := range map[string]struct {
		leg  *ormo.ExOrder
		want float64
	}{"taker enter": {taker.Enter, 0.2}, "taker exit": {taker.Exit, 0.2}, "maker enter": {maker.Enter, 0.08}, "maker exit": {maker.Exit, 0.2}} {
		if math.Abs(c.leg.Fee-c.want) > 1e-12 || math.Abs(c.leg.FeeQuote-c.want) > 1e-12 || c.leg.FeeType != "USDT" {
			t.Fatalf("%s fee = %v %v %q, want %v %v USDT", name, c.leg.Fee, c.leg.FeeQuote, c.leg.FeeType, c.want, c.want)
		}
	}
	ledger := taker.Ledger()
	if ledger == nil || ledger.Currency != "USDT" || math.Abs(ledger.EnterFees.Commission-0.2) > 1e-12 ||
		math.Abs(ledger.ExitFees.Commission-0.2) > 1e-12 || math.Abs(ledger.EnterFees.Total()+ledger.ExitFees.Total()-0.4) > 1e-12 {
		t.Fatalf("taker ledger terms = %+v, want 0.2 commission on each leg in USDT", ledger)
	}
	if !taker.DirtyEnter || !taker.DirtyExit {
		t.Fatalf("fills did not mark the legs dirty: enter=%v exit=%v", taker.DirtyEnter, taker.DirtyExit)
	}
	if math.Abs(taker.Profit+0.4) > 1e-12 || math.Abs(maker.Profit+0.28) > 1e-12 {
		t.Fatalf("profits = %v %v, want the fees -0.4 and -0.28", taker.Profit, maker.Profit)
	}
	if got := rig.cash("USDT"); math.Abs(got-(10_000-0.68)) > 1e-9 {
		t.Fatalf("cash = %v, want the initial 10000 less 0.68 of fees", got)
	}
	if managerExchange.calls != 0 || orderExchange.calls != 0 {
		t.Fatalf("fee calls manager=%d order=%d, want none: fees are the rule set's", managerExchange.calls, orderExchange.calls)
	}
}

// A simulated fill needs the account ledger. A manager whose account has none (no base currency) reports the
// configuration error and leaves the order untouched; it does not fall back to a venue fee calculation.
func TestOrderFillRequiresAccountLedger(t *testing.T) {
	orderExchange := &rateFeeExchange{rate: 0.01, currency: "ORDER"}
	state, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(state.Close)
	state.SetMode(core.ModeBacktest)
	mgr := &orders.SimBroker{EntryGate: orders.EntryGate{Account: "default"}, CallBack: func(*ormo.InOutOrder, bool) {}, ZeroAmts: map[string]int{}}
	mgr.BindRuntimeDeps(&biz.RuntimeDeps{
		Env: &rtenv.Env{Core: state, Config: config.NewSpec(&config.Config{}), Markets: exgmarket.MarketsOf(orderExchange)},
	})
	od := &ormo.InOutOrder{
		IOrder: &ormo.IOrder{ID: 1, Sid: 1, Symbol: "FEE/USDT", Timeframe: "1m"},
		Enter:  &ormo.ExOrder{Enter: true, Symbol: "FEE/USDT", Side: banexg.OdSideBuy, OrderType: banexg.OdTypeMarket, Amount: 2},
	}
	fillErr := mgr.FillPendingEnter(od, 100, 1)
	if fillErr == nil || fillErr.Code != core.ErrBadConfig {
		t.Fatalf("fill without a ledger: error = %v, want ErrBadConfig", fillErr)
	}
	if orderExchange.calls != 0 || od.Enter.Fee != 0 || od.Enter.Filled != 0 || od.Status != ormo.InOutStatusInit {
		t.Fatalf("order changed without a ledger: calls=%d fee=%v filled=%v status=%d", orderExchange.calls, od.Enter.Fee, od.Enter.Filled, od.Status)
	}
}
