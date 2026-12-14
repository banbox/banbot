package venue

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/market/rule"
)

func (a *ruleAccount) snapshot() ledger.AccountSnapshot {
	a.t.Helper()
	snapshot, err := a.borrow.Snapshot(context.Background())
	if err != nil {
		a.t.Fatal(err)
	}
	return snapshot
}

func (a *ruleAccount) lot(strategy ledger.StrategyID, instrument string) ledger.VirtualLot {
	a.t.Helper()
	for _, lot := range a.snapshot().Lots {
		if lot.Strategy == strategy && lot.Instrument.ID == instrument {
			return lot
		}
	}
	return ledger.VirtualLot{}
}

// wantLot checks a strategy lot's quantity and cost basis.
func (a *ruleAccount) wantLot(strategy ledger.StrategyID, instrument string, steps int64, basis string) {
	a.t.Helper()
	lot := a.lot(strategy, instrument)
	if lot.SignedSteps != steps {
		a.t.Fatalf("lot %s/%s = %d steps, want %d", strategy, instrument, lot.SignedSteps, steps)
	}
	wantDec(a.t, fmt.Sprintf("basis of %s/%s", strategy, instrument), lot.CostBasis, basis)
}

// invariant: the lots add up to the account position and the attributed cash to the account cash.
func (a *ruleAccount) invariant(instrument string) {
	a.t.Helper()
	snapshot := a.snapshot()
	net, actual := int64(0), int64(0)
	for _, lot := range snapshot.Lots {
		if lot.Instrument.ID == instrument {
			net += lot.SignedSteps
		}
	}
	for _, p := range snapshot.ActualPositions {
		if p.Instrument.ID == instrument {
			actual = p.SignedSteps
		}
	}
	for _, p := range snapshot.ExternalPositions {
		if p.Instrument.ID == instrument {
			net += p.SignedSteps
		}
	}
	exposure, err := a.store.Exposure(context.Background(), instrument)
	if err != nil {
		a.t.Fatal(err)
	}
	if net != actual || exposure.Net() != actual {
		a.t.Fatalf("lots %d, actual %d, book %d", net, actual, exposure.Net())
	}
	sum := snapshot.UnassignedCash.Sub(snapshot.PnLReclassification)
	for _, cash := range snapshot.SyntheticStrategyCash {
		sum = sum.Add(cash)
	}
	if !sum.Equal(snapshot.AccountSettledCash) {
		a.t.Fatalf("attributed cash %s, account cash %s", sum, snapshot.AccountSettledCash)
	}
}

// A split through the account path: every lot restated, the whole step the account holds beyond the lots'
// floors handed to the largest fraction, cash in lieu attributed per lot, targets of earlier plans carried
// in the new unit. Idempotent, and refused without a trace while an order is working.
func TestStoreSplitRestatesStrategyLots(t *testing.T) {
	eachBackend(t, func(t *testing.T, memory bool) {
		inst := aShare(t)
		a := ruleService(t, memory, inst)
		ctx := context.Background()
		a.event(ledger.BookEvent{ID: "roll-0102", Kind: ledger.EventRollDay, Calendar: "cn_stock", TradingDay: 20240102})
		for _, strategy := range []ledger.StrategyID{"a", "b"} {
			if _, err := a.target(strategy, inst, 100, "10"); err != nil {
				t.Fatal(err)
			}
		}
		a.settled("997989.98") // 2 × (1,000 + 5 commission + 0.01 transfer)
		a.event(ledger.BookEvent{ID: "roll-0103", Kind: ledger.EventRollDay, Calendar: "cn_stock", TradingDay: 20240103})

		// 200 × 1.005 = 201 at the account, 100.5 per lot: the extra share goes to the earlier lot, which
		// pays the other for half a share at the event price. No cash moves at the account.
		split := ledger.BookEvent{ID: "split-1", Kind: ledger.EventSplit, Instrument: inst.ID, Ratio: bd("1.005"), Price: bd("9.95")}
		a.event(split)
		a.wantLot("a", inst.ID, 101, "1004.98")
		a.wantLot("b", inst.ID, 100, "995.02")
		snapshot := a.snapshot()
		wantDec(t, "a pays half a share", snapshot.SyntheticStrategyCash["a"], "498990.01")
		wantDec(t, "b is paid half a share", snapshot.SyntheticStrategyCash["b"], "498999.97")
		wantDec(t, "unassigned", snapshot.UnassignedCash, "0")
		a.invariant(inst.ID)
		a.settled("997989.98")
		if applied, err := a.borrow.ApplyBookEvent(split); err != nil || applied {
			t.Fatalf("replayed split: %v %v", applied, err)
		}
		if applied, err := a.store.ApplyBookEvent(ctx, split); err != nil || applied {
			t.Fatalf("replayed split on the store: %v %v", applied, err)
		}
		a.wantLot("a", inst.ID, 101, "1004.98")
		split.Ratio = bd("2")
		if _, err := a.store.ApplyBookEvent(ctx, split); err == nil {
			t.Fatal("event identity reused with another ratio")
		}
		if p := a.venue.Position(inst.ID); p.Long.Total() != 201 {
			t.Fatalf("venue position %+v", p.Long)
		}

		// b rebalances to what it holds: a's target of the earlier plan (100) is carried as 101, so nothing trades
		orders, err := a.target("b", inst, 100, "9.95")
		if err != nil || len(orders) != 0 {
			t.Fatalf("carried target must follow the split: %+v %v", orders, err)
		}
		a.wantLot("a", inst.ID, 101, "1004.98")

		// 201 × 0.3 = 60.3: the account is paid 0.3 share in cash, which belongs to lot a (30.3)
		a.event(ledger.BookEvent{ID: "split-2", Kind: ledger.EventSplit, Instrument: inst.ID, Ratio: bd("0.3"), Price: bd("33")})
		a.wantLot("a", inst.ID, 30, "995.03") // 1,004.98 - 1,004.98 × 0.3 / 30.3
		a.wantLot("b", inst.ID, 30, "995.02")
		wantDec(t, "cash in lieu", a.snapshot().SyntheticStrategyCash["a"], "498999.91")
		wantDec(t, "realised on the fraction", a.lot("a", inst.ID).RealizedPnL, "-0.05")
		a.invariant(inst.ID)
		a.settled("997999.88")

		// rollback: an event the ledger refuses leaves nothing, and its identity stays free
		before := a.snapshot().Checkpoint
		over := ledger.BookEvent{ID: "rights", Kind: ledger.EventRights, Instrument: inst.ID, Ratio: bd("0.5"), Price: bd("8"), Steps: 31}
		if _, err := a.borrow.ApplyBookEvent(over); !errors.Is(err, ledger.ErrExceedsPosition) {
			t.Fatalf("oversubscription: %v", err)
		}
		if after := a.snapshot().Checkpoint; after != before {
			t.Fatalf("refused event moved the checkpoint %d -> %d", before, after)
		}
		a.settled("997999.88")

		// rights: 30 shares subscribed at 8, split over the lots by held quantity
		over.Steps = 30
		a.event(over)
		a.wantLot("a", inst.ID, 45, "1115.03")
		a.wantLot("b", inst.ID, 45, "1115.02")
		a.invariant(inst.ID)
		a.settled("997759.88")
	})
}

// A corporate action is refused, with nothing changed, while an order of the instrument is working.
func TestStoreSplitRefusedWithWorkingOrder(t *testing.T) {
	eachBackend(t, func(t *testing.T, memory bool) {
		inst := aShare(t)
		a := ruleService(t, memory, inst)
		a.event(ledger.BookEvent{ID: "roll-0102", Kind: ledger.EventRollDay, Calendar: "cn_stock", TradingDay: 20240102})
		if err := a.venue.SetLiquidity(context.Background(), inst.ID, 100); err != nil {
			t.Fatal(err)
		}
		if _, err := a.target("a", inst, 300, "10"); err != nil {
			t.Fatal(err)
		}
		a.wantLot("a", inst.ID, 100, "1000") // the rest of the order rests at the venue
		before := a.snapshot().Checkpoint
		split := ledger.BookEvent{ID: "split", Kind: ledger.EventSplit, Instrument: inst.ID, Ratio: bd("2")}
		var working *store.WorkingStateError
		if _, err := a.store.ApplyBookEvent(context.Background(), split); !errors.As(err, &working) || !errors.Is(err, store.ErrWorkingState) || len(working.Orders) != 1 {
			t.Fatalf("split with a working order: %v", err)
		}
		if _, err := a.borrow.ApplyBookEvent(split); !errors.Is(err, store.ErrWorkingState) {
			t.Fatalf("split with a working venue order: %v", err)
		}
		if after := a.snapshot().Checkpoint; after != before {
			t.Fatalf("refused split moved the checkpoint %d -> %d", before, after)
		}
		a.wantLot("a", inst.ID, 100, "1000")
		if p := a.venue.Position(inst.ID); p.Long.Total() != 100 {
			t.Fatalf("venue position %+v", p.Long)
		}
	})
}

// A US stock sold short through the account path: short opening, cover, cash, profit and fees to the cent.
// Borrow cost is not modelled.
func TestStoreUSStockShort(t *testing.T) {
	eachBackend(t, func(t *testing.T, memory bool) {
		inst := bookInstrument(t, "AAPL.US", "us_stock", rule.Spec{Symbol: "AAPL.US", Scope: "XNAS", Asset: "stock", Kind: rule.KindSpot, Quote: "USD",
			Fractional: true, QtyStep: 0.0001, ShortSell: rule.Yes}, 2, nil)
		a := ruleServiceIn(t, memory, "USD", nil, inst)
		a.event(ledger.BookEvent{ID: "roll-0601", Kind: ledger.EventRollDay, Calendar: "us_stock", TradingDay: 20260601})
		orders, err := a.target("a", inst, -1000000, "210") // 100 shares
		if err != nil || len(orders) != 1 || orders[0].Side != ledger.Sell {
			t.Fatal(orders, err)
		}
		a.wantLot("a", inst.ID, -1000000, "21000")
		wantDec(t, "short proceeds less fees", a.snapshot().SyntheticStrategyCash["a"], "520998.81") // 21,000 - 1 commission - 0.19 regulatory
		exposure, err := a.borrow.Exposure(context.Background(), inst.ID)
		if err != nil || exposure.Short.Total != 1000000 || exposure.Long.Total != 0 || !exposure.Short.Cost.Equal(bd("21000")) {
			t.Fatalf("exposure %+v %v", exposure, err)
		}
		a.invariant(inst.ID)
		a.settled("1020998.81")
		equity, err := a.snapshot().Equity(map[string]dnum.Dec{inst.ID: bd("205")})
		if err != nil {
			t.Fatal(err)
		}
		wantDec(t, "equity with the short marked at 205", equity, "1000498.81")

		a.event(ledger.BookEvent{ID: "roll-0602", Kind: ledger.EventRollDay, Calendar: "us_stock", TradingDay: 20260602})
		if orders, err = a.target("a", inst, 0, "200"); err != nil || len(orders) != 1 || orders[0].Side != ledger.Buy {
			t.Fatal(orders, err)
		}
		snapshot := a.snapshot()
		wantDec(t, "cover", snapshot.SyntheticStrategyCash["a"], "500997.81") // + 1,000 profit - 1 commission
		wantDec(t, "untouched strategy", snapshot.SyntheticStrategyCash["b"], "500000")
		totals, err := a.borrow.StrategyTotals(context.Background(), "a")
		if err != nil {
			t.Fatal(err)
		}
		wantDec(t, "fees", totals.Fees, "2.19")
		a.invariant(inst.ID)
		a.settled("1000997.81")
	})
}

// Swap and coupon are attributed to the lots that hold the instrument, per side, with a deterministic
// remainder; what the account's net position does not explain is posted to the unassigned balance.
func TestStoreSwapAndCouponAttribution(t *testing.T) {
	eachBackend(t, func(t *testing.T, memory bool) {
		fx := bookInstrument(t, "EUR/USD", "forex", rule.Spec{Symbol: "EUR/USD", Scope: "oanda", Asset: "forex", Kind: rule.KindSpot, Base: "EUR", Quote: "USD", QtyStep: 1000, Tick: 0.00001}, 2, nil)
		bond := bookInstrument(t, "US10Y", "bond", rule.Spec{Symbol: "US10Y", Scope: "XNYS", Asset: "bond", Kind: rule.KindSpot, Quote: "USD", Tick: 0.01}, 2, nil)
		a := ruleServiceIn(t, memory, "USD", nil, fx)
		a.event(ledger.BookEvent{ID: "roll-fx", Kind: ledger.EventRollDay, Calendar: "forex", TradingDay: 20240102})
		if _, err := a.target("a", fx, 100, "1.08"); err != nil { // long 100,000
			t.Fatal(err)
		}
		if _, err := a.target("b", fx, -40, "1.08"); err != nil { // short 40,000: the account is long 60,000
			t.Fatal(err)
		}
		a.invariant(fx.ID)
		a.settled("1000000")
		// long pays 0.00001, short receives 0.000004 per unit: a -1.00, b +0.16; the account (net long
		// 60,000) pays 0.60, so 0.24 of the strategies' net 0.84 is the unassigned balance's
		swap := ledger.BookEvent{ID: "swap", Kind: ledger.EventSwap, Instrument: fx.ID, PerUnit: bd("-0.00001"), PerUnitShort: bd("0.000004")}
		a.event(swap)
		snapshot := a.snapshot()
		wantDec(t, "long pays", snapshot.SyntheticStrategyCash["a"], "499999")
		wantDec(t, "short receives", snapshot.SyntheticStrategyCash["b"], "500000.16")
		wantDec(t, "internal crossing", snapshot.UnassignedCash, "0.24")
		wantDec(t, "lot funding", a.lot("a", fx.ID).Funding, "-1")
		a.invariant(fx.ID)
		a.settled("999999.4")
		if applied, err := a.borrow.ApplyBookEvent(swap); err != nil || applied {
			t.Fatalf("replayed swap: %v %v", applied, err)
		}
		a.settled("999999.4")

		// a venue total: split by quantity, the odd cent to the largest remainder
		a.event(ledger.BookEvent{ID: "swap-2", Kind: ledger.EventSwap, Instrument: fx.ID, Amount: bd("-0.1")})
		snapshot = a.snapshot()
		wantDec(t, "100/140 of -0.10", snapshot.SyntheticStrategyCash["a"], "499998.93")
		wantDec(t, "40/140 of -0.10", snapshot.SyntheticStrategyCash["b"], "500000.13")
		a.invariant(fx.ID)

		// coupon: 0.03 per unit of face on 100,000 and 200,000 of face
		a = ruleServiceIn(t, memory, "USD", nil, bond)
		a.event(ledger.BookEvent{ID: "roll-bond", Kind: ledger.EventRollDay, Calendar: "bond", TradingDay: 20240102})
		if _, err := a.target("a", bond, 100000, "98.5"); err != nil {
			t.Fatal(err)
		}
		if _, err := a.target("b", bond, 200000, "98.5"); err != nil {
			t.Fatal(err)
		}
		before := a.snapshot()
		a.event(ledger.BookEvent{ID: "coupon", Kind: ledger.EventCoupon, Instrument: bond.ID, PerUnit: bd("0.03")})
		after := a.snapshot()
		wantDec(t, "coupon a", after.SyntheticStrategyCash["a"].Sub(before.SyntheticStrategyCash["a"]), "3000")
		wantDec(t, "coupon b", after.SyntheticStrategyCash["b"].Sub(before.SyntheticStrategyCash["b"]), "6000")
		wantDec(t, "coupon account", after.AccountSettledCash.Sub(before.AccountSettledCash), "9000")
		a.invariant(bond.ID)
	})
}

// An instrument settled in another currency than the account's base: cash and attribution stay in that
// currency, risk and value are read in the base currency through the injected rates, and a missing rate
// makes the value unavailable instead of zero.
func TestStoreForeignCurrencyInstrument(t *testing.T) {
	eachBackend(t, func(t *testing.T, memory bool) {
		inst := bookInstrument(t, "0700.HK", "hk_stock", rule.Spec{Symbol: "0700.HK", Scope: "XHKG", Asset: "stock", Kind: rule.KindSpot, Quote: "HKD", Lot: 100}, 2, nil)
		ctx := context.Background()

		// without rates the account does not admit the instrument
		plain := ruleServiceIn(t, memory, "CNY", nil)
		err := plain.borrow.RegisterAccountQuotes([]ledger.Instrument{inst}, func(_ context.Context, id string, now int64) (ledger.VisibleQuote, error) {
			return plain.quote(id, now), nil
		}, nil)
		if !errors.Is(err, ledger.ErrUnsupported) {
			t.Fatalf("foreign instrument without FX rates: %v", err)
		}

		rates := ledger.FXTable{"HKD/USD": bd("0.125")}
		a := ruleServiceIn(t, memory, "USD", rates, inst)
		a.event(ledger.BookEvent{ID: "roll-0102", Kind: ledger.EventRollDay, Calendar: "hk_stock", TradingDay: 20240102})
		if _, err := a.target("a", inst, 200, "300"); err != nil {
			t.Fatal(err)
		}
		snapshot := a.snapshot()
		hkd := snapshot.Currency("HKD")
		var fee dnum.Dec
		a.view(func(b *ledger.Book) {
			wantDec(t, "book HKD", b.Cash("HKD").Total(), hkd.Settled.String())
		})
		fee = bd("-60000").Sub(hkd.Settled)
		if !fee.IsPositive() || !hkd.Strategies["a"].Equal(hkd.Settled) || !hkd.Fees["a"].Equal(fee) || !hkd.Unassigned.IsZero() {
			t.Fatalf("HKD attribution %+v (fee %s)", hkd, fee)
		}
		wantDec(t, "base cash untouched", snapshot.AccountSettledCash, "1000000")
		wantDec(t, "base strategy cash untouched", snapshot.SyntheticStrategyCash["a"], "500000")
		wantDec(t, "strategy cash in base", snapshot.StrategyCash()["a"], bd("500000").Add(hkd.Settled.Mul(bd("0.125"))).String())
		equity, err := snapshot.Equity(map[string]dnum.Dec{inst.ID: bd("310")})
		if err != nil {
			t.Fatal(err)
		}
		// 200 shares at 310 HKD = 62,000 HKD; the account paid 60,000 HKD and the fee
		wantDec(t, "equity in base", equity, bd("1000000").Add(bd("2000").Sub(fee).Mul(bd("0.125"))).String())
		a.settled("1000000")
		if got := a.venue.Cash("HKD"); !got.Equal(hkd.Settled) {
			t.Fatalf("venue HKD cash %s, account %s", got, hkd.Settled)
		}

		// dividend in HKD: receivable of the holder at the ex-date, paid in HKD
		a.event(ledger.BookEvent{ID: "div", Kind: ledger.EventDividend, Instrument: inst.ID, PerUnit: bd("2.4")})
		snapshot = a.snapshot()
		if len(snapshot.Receivables) != 1 || snapshot.Receivables[0].Strategy != "a" || snapshot.Receivables[0].Currency != "HKD" || !snapshot.Receivables[0].Amount.Equal(bd("480")) {
			t.Fatalf("receivables %+v", snapshot.Receivables)
		}
		wantDec(t, "receivable counts in base value", snapshot.StrategyCash()["a"], bd("500000").Add(hkd.Settled.Add(bd("480")).Mul(bd("0.125"))).String())
		a.event(ledger.BookEvent{ID: "div-pay", Kind: ledger.EventDividendPay, Ref: "div"})
		snapshot = a.snapshot()
		paid := snapshot.Currency("HKD")
		wantDec(t, "dividend paid in HKD", paid.Strategies["a"].Sub(hkd.Strategies["a"]), "480")
		wantDec(t, "HKD cash", paid.Settled.Sub(hkd.Settled), "480")
		if len(snapshot.Receivables) != 0 {
			t.Fatalf("paid receivable still listed %+v", snapshot.Receivables)
		}
		if _, err := a.borrow.ApplyBookEvent(ledger.BookEvent{ID: "div-pay-2", Kind: ledger.EventDividendPay, Ref: "div"}); err == nil {
			t.Fatal("dividend paid twice")
		}

		// conversion: unassigned cash of both currencies
		a.event(ledger.BookEvent{ID: "fx", Kind: ledger.EventConvert, Currency: "USD", ToCurrency: "HKD", Amount: bd("1000"), Rate: bd("8")})
		snapshot = a.snapshot()
		wantDec(t, "USD sold", snapshot.UnassignedCash, "-1000")
		wantDec(t, "HKD bought", snapshot.Currency("HKD").Unassigned, "8000")
		a.settled("999000")

		// a missing rate: the value is unavailable, never zero, and no new risk is taken on it
		a.store.Env().SetFX(ledger.FXTable{})
		snapshot = a.snapshot()
		if len(snapshot.MissingRates) == 0 {
			t.Fatal("missing rate not reported")
		}
		if _, err := snapshot.Equity(map[string]dnum.Dec{inst.ID: bd("310")}); !errors.Is(err, ledger.ErrValueUnavailable) {
			t.Fatalf("equity without a rate: %v", err)
		}
		if _, err := a.target("a", inst, 300, "300"); !errors.Is(err, ledger.ErrValueUnavailable) {
			t.Fatalf("order without a rate: %v", err)
		}
		a.store.Env().SetFX(rates)
		if _, err := a.store.ApplyBookEvent(ctx, ledger.BookEvent{ID: "dep", Kind: ledger.EventDeposit, Currency: "USD", Amount: bd("1")}); !errors.Is(err, ledger.ErrUnsupported) {
			t.Fatalf("base-currency deposit as a book event: %v", err)
		}
	})
}

// Two-sided positions: the account holds long and short of a hedged instrument at once, with today /
// yesterday buckets on each side; the venue report reconciles both sides.
func TestStoreTwoSidedPosition(t *testing.T) {
	eachBackend(t, func(t *testing.T, memory bool) {
		inst := cnFuture(t, "rb2410", "rb", "XSGE", 10, 1, func(s *rule.Spec) { s.Cover = "close_today" })
		a := ruleService(t, memory, inst)
		ctx := context.Background()
		a.event(ledger.BookEvent{ID: "roll-0102", Kind: ledger.EventRollDay, Calendar: "cn_future", TradingDay: 20240102})
		if _, err := a.target("a", inst, 10, "3500"); err != nil {
			t.Fatal(err)
		}
		a.settled("999965")
		a.event(ledger.BookEvent{ID: "roll-0103", Kind: ledger.EventRollDay, Calendar: "cn_future", TradingDay: 20240103})

		// a manual trade opens 4 short at the venue while the account is long 10
		submit := func(id string, side ledger.OrderSide, offset rule.Offset, steps int64, price string) ledger.SubmitReceipt {
			t.Helper()
			a.at += 10
			p := bd(price)
			receipt, err := a.venue.Submit(ctx, ledger.OrderIntent{ID: id, Instrument: inst, Side: side, Offset: offset, Steps: steps, ReduceOnly: offset >= rule.OffsetClose,
				Observation: ledger.ExecutionObservation{Price: p, Bid: p, Ask: p, AtMS: a.at, ValidUntilMS: 1 << 50}, SubmitAtMS: a.at}, "client-"+id)
			if err != nil {
				t.Fatal(err)
			}
			return receipt
		}
		manual := submit("manual-open", ledger.Sell, rule.OffsetOpen, 4, "3510")
		if manual.Rejected || len(manual.Fills) != 1 {
			t.Fatalf("manual short open %+v", manual)
		}
		fill := manual.Fills[0]
		if applied, err := a.borrow.ApplyExternalPosition(store.ExternalPositionEvent{ID: "ext-open", Kind: ledger.ExternalCashChange, Instrument: store.StripRules(inst), Side: ledger.Sell, Offset: rule.OffsetOpen,
			Steps: 4, Price: fill.Price, Fee: fill.Fee, AtMS: fill.AtMS}); err != nil || !applied {
			t.Fatal(applied, err)
		}
		// the quarantined trade is attributed to strategy b: a is long 10, b short 4, the account holds both sides
		if applied, err := a.borrow.AttributeExternal(store.ExternalAttribution{ID: "attribute", Instrument: store.StripRules(inst), Strategy: "b", Lot: "lot", ExpectedSignedSteps: -4, AtMS: fill.AtMS}); err != nil || !applied {
			t.Fatal(applied, err)
		}
		exposure, err := a.borrow.Exposure(ctx, inst.ID)
		if err != nil {
			t.Fatal(err)
		}
		if exposure.Long.Total != 10 || exposure.Long.Yesterday != 10 || exposure.Long.Sellable != 10 || exposure.Short.Total != 4 || exposure.Short.Today != 4 || exposure.Net() != 6 {
			t.Fatalf("exposure %+v", exposure)
		}
		wantDec(t, "short basis", exposure.Short.Cost, "140400")
		var actual ledger.VirtualLot
		for _, p := range a.snapshot().ActualPositions {
			if p.Instrument.ID == inst.ID {
				actual = p
			}
		}
		if actual.SignedSteps != 6 || actual.Sides == nil || actual.Sides.LongSteps != 10 || actual.Sides.ShortSteps != 4 {
			t.Fatalf("actual position %+v %+v", actual, actual.Sides)
		}
		a.wantLot("a", inst.ID, 10, "350000")
		a.wantLot("b", inst.ID, -4, "140400")
		a.invariant(inst.ID)
		snapshot := a.snapshot()
		wantDec(t, "opening the other side realises nothing", snapshot.AccountSettledCash, bd("999965").Sub(fill.Fee).String())
		wantDec(t, "the opening fee follows the attribution", snapshot.SyntheticStrategyCash["b"], bd("500000").Sub(fill.Fee).String())
		// both sides marked: long 10 × 10 × (3520 - 3500), short 4 × 10 × (3510 - 3520)
		wantDec(t, "two-sided unrealised", actual.Unrealized(bd("3520")), "1600")
		venue, err := a.venue.Snapshot(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if report := venue.Buckets[inst.ID]; report.Long == nil || report.Short == nil || report.Long.Total != 10 || report.Long.Today != 0 || report.Short.Total != 4 || report.Short.Today != 4 {
			t.Fatalf("venue report %+v", venue.Buckets)
		}
		a.settled(bd("999965").Sub(fill.Fee).String()) // reconciles both sides with the venue
		// a venue report whose sides differ from the ledger fails although the net agrees
		a.at += 10
		if _, err := a.store.Reconcile(ctx, store.AccountReconciliation{ID: "bad-sides", AccountCash: snapshot.AccountSettledCash, Positions: map[string]int64{inst.ID: 6},
			Buckets: map[string]ledger.VenuePosition{inst.ID: {Long: &ledger.VenueSide{Total: 8, TodayKnown: true}, Short: &ledger.VenueSide{Total: 2, Today: 2, TodayKnown: true}}}, AtMS: a.at}); !errors.Is(err, store.ErrReconciliationPositionMismatch) {
			t.Fatalf("mismatching sides: %v", err)
		}

		// the venue fills each flag against its own bucket: nothing of the short is yesterday's
		if r := submit("cy", ledger.Buy, rule.OffsetCloseYesterday, 4, "3505"); !r.Rejected {
			t.Fatalf("close-yesterday of today's short must be rejected: %+v", r)
		}
		if r := submit("ct-over", ledger.Buy, rule.OffsetCloseToday, 5, "3505"); !r.Rejected {
			t.Fatalf("close-today beyond the bucket must be rejected: %+v", r)
		}

		// daily mark with both sides open: each lot realises its own variation, the account the sum
		a.event(ledger.BookEvent{ID: "mtm-0103", Kind: ledger.EventMarkToMarket, Instrument: inst.ID, Price: bd("3520")})
		a.wantLot("a", inst.ID, 10, "352000")
		a.wantLot("b", inst.ID, -4, "140800")
		a.invariant(inst.ID)
		marked := bd("999965").Sub(fill.Fee).Add(bd("1600"))
		a.settled(marked.String())

		// b flattens: the owner's buy unwinds the account's short side with the flag of its bucket
		orders, err := a.target("b", inst, 0, "3505")
		if err != nil || len(orders) != 1 || orders[0].Offset != rule.OffsetCloseToday || orders[0].Steps != 4 || orders[0].ReduceOnly {
			t.Fatalf("unwinding the short side: %+v %v", orders, err)
		}
		exposure, _ = a.store.Exposure(ctx, inst.ID)
		if exposure.Short.Total != 0 || exposure.Long.Total != 10 {
			t.Fatalf("exposure after the close %+v", exposure)
		}
		a.wantLot("b", inst.ID, 0, "0")
		a.invariant(inst.ID)
		// short 4 × 10 × (3520 - 3505) = 600 since the mark; close-today fee 140,200 × 0.0001
		a.settled(marked.Add(bd("600")).Sub(bd("14.02")).String())
		wantDec(t, "b: -fee +(-400 mark) +600 - fee", a.snapshot().SyntheticStrategyCash["b"], bd("500000").Sub(fill.Fee).Add(bd("200")).Sub(bd("14.02")).String())
	})
}

// Physical delivery and live option expiry stay explicitly unsupported; a cash-settled dated contract
// settles through the terminal path and closes the strategy lots.
func TestStoreExpiryEvents(t *testing.T) {
	eachBackend(t, func(t *testing.T, memory bool) {
		const expiry = int64(1734710400000)
		spec := rule.Spec{Symbol: "ESZ4", Scope: "XCME", Asset: "future", Kind: rule.KindFuture, Product: "ES", Quote: "USD", Settle: "USD", Multiplier: 50, Tick: 0.25, Delivery: "cash"}
		dated := func(s *ledger.InstrumentSpec) { s.ExpiryMS = expiry }
		es := bookInstrument(t, "ESZ4", "us_future", spec, 2, dated)
		spec.Symbol, spec.Product, spec.Multiplier, spec.Tick, spec.Delivery = "CLZ4", "CL", 1000, 0.01, "physical"
		cl := bookInstrument(t, "CLZ4", "us_future", spec, 2, dated)
		a := ruleServiceIn(t, memory, "USD", nil, es, cl)
		a.event(ledger.BookEvent{ID: "roll", Kind: ledger.EventRollDay, Calendar: "us_future", TradingDay: 20241216})
		if _, err := a.target("a", es, 2, "5000"); err != nil {
			t.Fatal(err)
		}
		a.settled("999995.5")
		var unsupported *ledger.UnsupportedError
		for _, apply := range []func(ledger.BookEvent) (bool, error){a.borrow.ApplyBookEvent, func(ev ledger.BookEvent) (bool, error) { return a.store.ApplyBookEvent(context.Background(), ev) }} {
			if _, err := apply(ledger.BookEvent{ID: "cl-expiry", Kind: ledger.EventExpiry, Instrument: cl.ID, Price: bd("70"), AtMS: expiry}); !errors.As(err, &unsupported) {
				t.Fatalf("physical delivery: %v", err)
			}
			if _, err := apply(ledger.BookEvent{ID: "es-early", Kind: ledger.EventExpiry, Instrument: es.ID, Price: bd("5010"), AtMS: expiry - 1}); err == nil {
				t.Fatal("expiry before the contract's expiry")
			}
		}
		settle := ledger.BookEvent{ID: "es-expiry", Kind: ledger.EventExpiry, Instrument: es.ID, Price: bd("5010"), AtMS: expiry}
		a.at = expiry
		a.event(settle)
		if lot := a.lot("a", es.ID); lot.SignedSteps != 0 {
			t.Fatalf("lot survives expiry: %+v", lot)
		}
		wantDec(t, "settled at the final price", a.snapshot().SyntheticStrategyCash["a"], "500995.5") // 2 × 50 × 10 - 4.5
		a.settled("1000995.5")
		if applied, err := a.borrow.ApplyBookEvent(settle); err != nil || applied {
			t.Fatalf("replayed expiry: %v %v", applied, err)
		}
	})
}
