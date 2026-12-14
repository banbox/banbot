package venue

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/market/rule"
)

// durableRuleService opens (or reopens) a CNY account on SQLite with a durable paper venue. bind lists the
// rule-derived descriptors handed to the account before its venue is bound.
func durableRuleService(t *testing.T, root string, first bool, bind, instruments []ledger.Instrument) (*ruleAccount, func(), error) {
	t.Helper()
	registry := &account.AccountRegistry{}
	owner, err := registry.Acquire(ledger.AccountKey{VenueSessionIdentity: "paper", Account: "rules", SettlementDomain: "CNY"})
	if err != nil {
		t.Fatal(err)
	}
	venue, err := NewDurablePaperAdapter(bd("1000000"), dnum.Zero, dnum.Zero, PaperBidAsk)
	if err != nil {
		t.Fatal(err)
	}
	service, err := account.NewSharedAccount(owner, account.SharedExecutionOptions{StorePath: filepath.Join(root, "execution.db"), SenderLeaseDir: filepath.Join(root, "leases"),
		Adapter: venue, AuthoritativeSnapshot: true, Instruments: bind})
	if err != nil {
		registry.Close()
		return nil, nil, err
	}
	borrow := service.Borrow()
	closeAll := func() { borrow.Release(); registry.Close(); service.Close() }
	a := &ruleAccount{t: t, borrow: borrow, venue: venue, store: service.AccountStore, price: map[string]string{}, at: 1704160000000}
	if first {
		for _, event := range []ledger.CashEvent{{ID: "initial", Kind: ledger.Reconciliation, AccountDelta: bd("1000000"), Postings: []ledger.CashPosting{{Amount: bd("1000000")}}},
			{ID: "capital", Kind: ledger.CapitalTransfer, Postings: []ledger.CashPosting{{Strategy: "a", Amount: bd("500000")}, {Strategy: "b", Amount: bd("500000")}, {Amount: bd("-1000000")}}}} {
			if _, err := a.store.ApplyCashEvent(context.Background(), event); err != nil {
				t.Fatal(err)
			}
		}
		limit := bd("100000000")
		if err := borrow.RegisterRiskPolicy("v1", ledger.PortfolioRisk{MarginRate: bd("0.2"), MaxAccountMargin: limit, MaxVirtualGross: limit, StrategyGrossLimits: map[ledger.StrategyID]dnum.Dec{"a": limit, "b": limit}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := borrow.Reconcile("ready", 0); err != nil {
		t.Fatal(err)
	}
	if err := borrow.RegisterAccountQuotes(instruments, func(_ context.Context, id string, now int64) (ledger.VisibleQuote, error) {
		return a.quote(id, now), nil
	}, nil); err != nil {
		t.Fatal(err)
	}
	return a, closeAll, nil
}

// A durable paper venue replays rule-bound orders after a restart: the rule sets are bound before the
// venue, and an order filled in parts pays its per-order minimum commission once, before and after replay.
func TestDurablePaperReplaysRuleBoundOrders(t *testing.T) {
	share := aShare(t)
	future := cnFuture(t, "rb2410", "rb", "XSGE", 10, 1, func(s *rule.Spec) { s.Cover = "close_today" })
	instruments := []ledger.Instrument{share, future}
	root := t.TempDir()
	ctx := context.Background()
	a, closeAll, err := durableRuleService(t, root, true, instruments, instruments)
	if err != nil {
		t.Fatal(err)
	}
	a.event(ledger.BookEvent{ID: "roll-stock", Kind: ledger.EventRollDay, Calendar: "cn_stock", TradingDay: 20240102})
	a.event(ledger.BookEvent{ID: "roll-future", Kind: ledger.EventRollDay, Calendar: "cn_future", TradingDay: 20240102})
	if err := a.venue.SetLiquidity(context.Background(), share.ID, 100); err != nil {
		t.Fatal(err)
	}
	// 300 shares at 10 in three fills of 100: the 5 minimum commission is charged once for the order
	orders, err := a.target("a", share, 300, "10")
	if err != nil || len(orders) != 1 {
		t.Fatal(orders, err)
	}
	a.wantLot("a", share.ID, 100, "1000")
	for n := 0; n < 2; n++ {
		a.at += 10
		q := ledger.VisibleQuote{Bid: bd("10"), Ask: bd("10"), AtMS: a.at, ReceivedMS: a.at, ValidUntilMS: 1 << 50, Bar: a.at}
		if err := a.borrow.AdvancePaperQuote(ctx, share.ID, q, a.at); err != nil {
			t.Fatal(err)
		}
	}
	a.wantLot("a", share.ID, 300, "3000")
	query := func(venue *PaperAdapter) []ledger.FillReport {
		t.Helper()
		result, err := venue.Query(ctx, "", "paper:"+orders[0].ID)
		if err != nil || !result.Found {
			t.Fatal(result, err)
		}
		return result.Receipt.Fills
	}
	fills := query(a.venue)
	if len(fills) != 3 {
		t.Fatalf("fills %+v", fills)
	}
	wantFee(t, "first part carries the minimum", *fills[0].Fees, "5.01", "5", "0", "0.01", "0", "0")
	wantFee(t, "second part", *fills[1].Fees, "0.01", "0", "0", "0.01", "0", "0")
	wantFee(t, "third part", *fills[2].Fees, "0.01", "0", "0", "0.01", "0", "0")
	a.settled("996994.97") // the same 5.03 a single fill of 3,000 pays
	totals, err := a.borrow.StrategyTotals(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	wantDec(t, "strategy fees", totals.Fees, "5.03")

	// a two-sided futures position at the venue, in the journal with its buckets
	if _, err := a.target("b", future, 10, "3500"); err != nil {
		t.Fatal(err)
	}
	a.settled("996959.97")
	// a dividend declared before the restart is paid after it to the holder at the ex-date
	a.event(ledger.BookEvent{ID: "div", Kind: ledger.EventDividend, Instrument: share.ID, PerUnit: bd("0.5")})
	old := a.venue
	closeAll()

	// the journal holds rule-bound orders: the venue cannot be bound before their rule sets
	if _, _, err := durableRuleService(t, root, false, nil, instruments); !errors.Is(err, ledger.ErrRulesUnbound) {
		t.Fatalf("replay without bound instruments: %v", err)
	}
	a, closeAll, err = durableRuleService(t, root, false, instruments, instruments)
	if err != nil {
		t.Fatal(err)
	}
	defer closeAll()
	assertPaperReplay(t, old, a.venue)
	replayed := query(a.venue)
	if len(replayed) != 3 {
		t.Fatalf("replayed fills %+v", replayed)
	}
	for n := range fills {
		if !replayed[n].Fee.Equal(fills[n].Fee) || replayed[n].EventID != fills[n].EventID || replayed[n].Steps != fills[n].Steps {
			t.Fatalf("fill %d replayed as %+v, was %+v", n, replayed[n], fills[n])
		}
	}
	if p := a.venue.Position(future.ID); p.Long.Today != 10 || p.Long.Yesterday != 0 {
		t.Fatalf("replayed futures buckets %+v", p.Long)
	}
	a.at += 1000
	a.plans = 10
	a.price[share.ID], a.price[future.ID] = "10", "3500"
	a.settled("996959.97")

	// the replayed venue goes on: next day the shares are sellable and the futures are yesterday's
	a.event(ledger.BookEvent{ID: "roll-stock-2", Kind: ledger.EventRollDay, Calendar: "cn_stock", TradingDay: 20240103})
	a.event(ledger.BookEvent{ID: "roll-future-2", Kind: ledger.EventRollDay, Calendar: "cn_future", TradingDay: 20240103})
	if err := a.venue.SetLiquidity(context.Background(), share.ID, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := a.target("a", share, 0, "11"); err != nil {
		t.Fatal(err)
	}
	closing, err := a.target("b", future, 0, "3510")
	if err != nil || len(closing) != 1 || closing[0].Offset != rule.OffsetCloseYesterday {
		t.Fatalf("close after replay %+v %v", closing, err)
	}
	// + 3,300 - 5 - 1.65 stamp - 0.03 transfer; + 1,000 futures profit - 35.1 commission
	a.settled("1001218.19")
	if receivables := a.snapshot().Receivables; len(receivables) != 1 || receivables[0].Strategy != "a" || !receivables[0].Amount.Equal(bd("150")) {
		t.Fatalf("receivable after the restart %+v", receivables)
	}
	before := a.snapshot().SyntheticStrategyCash["a"]
	a.event(ledger.BookEvent{ID: "div-pay", Kind: ledger.EventDividendPay, Ref: "div"})
	wantDec(t, "dividend paid to the ex-date holder", a.snapshot().SyntheticStrategyCash["a"].Sub(before), "150")
	a.settled("1001368.19")
}

// The simulated venue fills each open/close flag against its own bucket and charges the close-today rate.
func TestPaperVenueBuckets(t *testing.T) {
	inst := cnFuture(t, "rb2410", "rb", "XSGE", 10, 1, func(s *rule.Spec) { s.Cover = "close_today" })
	venue, err := NewPaperAdapter(bd("1000000"), dnum.Zero, dnum.Zero)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	at := int64(1704160000000)
	submit := func(id string, side ledger.OrderSide, offset rule.Offset, steps int64, price string) ledger.SubmitReceipt {
		t.Helper()
		at += 10
		p := bd(price)
		receipt, err := venue.Submit(ctx, ledger.OrderIntent{ID: id, Instrument: inst, Side: side, Offset: offset, Steps: steps, ReduceOnly: offset >= rule.OffsetClose,
			Observation: ledger.ExecutionObservation{Price: p, Bid: p, Ask: p, AtMS: at, ValidUntilMS: 1 << 50}, SubmitAtMS: at}, "client-"+id)
		if err != nil {
			t.Fatal(err)
		}
		return receipt
	}
	if err := venue.RollDay(context.Background(), "cn_future", 20240102); err != nil {
		t.Fatal(err)
	}
	if r := submit("open-1", ledger.Buy, rule.OffsetOpen, 10, "3500"); r.Rejected || !r.Fills[0].Fee.Equal(bd("35")) {
		t.Fatalf("open %+v", r)
	}
	if err := venue.RollDay(context.Background(), "cn_future", 20240103); err != nil {
		t.Fatal(err)
	}
	if err := venue.RollDay(context.Background(), "cn_future", 20240103); err != nil {
		t.Fatalf("a repeated roll is a no-op: %v", err)
	}
	if err := venue.RollDay(context.Background(), "cn_future", 20240101); err == nil {
		t.Fatal("rolled back to an earlier trading day")
	}
	submit("open-2", ledger.Buy, rule.OffsetOpen, 5, "3500")
	submit("open-short", ledger.Sell, rule.OffsetOpen, 3, "3500")
	p := venue.Position(inst.ID)
	if p.Long.Yesterday != 10 || p.Long.Today != 5 || p.Short.Today != 3 || p.Net() != 12 {
		t.Fatalf("venue position %+v", p)
	}
	snapshot, _ := venue.Snapshot(ctx)
	if report := snapshot.Buckets[inst.ID]; snapshot.Positions[inst.ID] != 12 || report.Long.Total != 15 || report.Long.Today != 5 || report.Short.Total != 3 {
		t.Fatalf("venue report %+v", snapshot)
	}
	if r := submit("ct-over", ledger.Sell, rule.OffsetCloseToday, 6, "3500"); !r.Rejected {
		t.Fatal("close-today beyond today's bucket")
	}
	if r := submit("cy-over", ledger.Sell, rule.OffsetCloseYesterday, 11, "3500"); !r.Rejected {
		t.Fatal("close-yesterday beyond yesterday's bucket")
	}
	cash := venue.Cash("")
	today := submit("ct", ledger.Sell, rule.OffsetCloseToday, 5, "3510")
	yesterday := submit("cy", ledger.Sell, rule.OffsetCloseYesterday, 10, "3510")
	if today.Rejected || yesterday.Rejected {
		t.Fatal(today, yesterday)
	}
	wantDec(t, "close-today fee", today.Fills[0].Fee, "17.55")
	wantDec(t, "close-yesterday fee", yesterday.Fills[0].Fee, "35.1")
	// 15 lots × 10 × 10 profit less the two fees
	wantDec(t, "cash", venue.Cash("").Sub(cash), "1447.35")
	if p := venue.Position(inst.ID); p.Long.Total() != 0 || p.Short.Total() != 3 {
		t.Fatalf("venue position after the closes %+v", p)
	}
}
