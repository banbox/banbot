package venue

import (
	"context"
	"strings"
	"testing"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

const feeMinuteMS = 60000

// bnbSession serves BNB/USDT:USDT minute opens, the price a BNB commission is valued at.
type bnbSession struct {
	*fakeBanexgSession
	open    map[int64]float64 // minute start -> open
	fetches int
}

func (s *bnbSession) GetMarket(symbol string) (*banexg.Market, *errs.Error) {
	switch symbol {
	case "BTC/USDT:USDT":
		return &banexg.Market{Symbol: symbol, Base: "BTC", Quote: "USDT", Settle: "USDT"}, nil
	case "BNB/USDT:USDT":
		return &banexg.Market{Symbol: symbol, Base: "BNB", Quote: "USDT", Settle: "USDT"}, nil
	}
	return nil, errs.NewMsg(errs.CodeSymbolInvalid, "no market %s", symbol)
}

func (s *bnbSession) FetchOHLCV(symbol, timeframe string, since int64, _ int, _ map[string]any) ([]*banexg.Kline, *errs.Error) {
	if symbol != "BNB/USDT:USDT" || timeframe != "1m" {
		return nil, errs.NewMsg(errs.CodeParamInvalid, "unexpected %s %s", symbol, timeframe)
	}
	s.fetches++
	if open, ok := s.open[since]; ok {
		return []*banexg.Kline{{Time: since, Open: open, High: open, Low: open, Close: open + 1}}, nil
	}
	return nil, nil
}

// feeOrder is a filled order of 0.4 BTC at 100 in two fills, each charged in its own asset.
func feeOrder(clientID string, fees ...banexg.Fee) *banexg.Order {
	raw := &banexg.Order{ID: "venue-1", ClientOrderID: clientID, Symbol: "BTC/USDT:USDT", Side: string(ledger.Buy), Status: banexg.OdStatusFilled, Amount: .4, Filled: .4, Cost: 40, Average: 100, LastUpdateTimestamp: 3 * feeMinuteMS}
	list := make([]*banexg.Fee, len(fees))
	for i := range fees {
		list[i] = &fees[i]
		at := int64(feeMinuteMS*(i+1)) + 5
		raw.Trades = append(raw.Trades, &banexg.Trade{ID: []string{"t1", "t2"}[i], Order: raw.ID, Symbol: raw.Symbol, Side: raw.Side, Amount: .2, Price: 100, Cost: 20, Timestamp: at, Fee: list[i]})
	}
	raw.Fee = banexg.SumFees(list)
	return raw
}

func TestBanexgFeeInAnotherAssetKeepsCashReconciled(t *testing.T) {
	bnb := banexg.Fee{Currency: "BNB", Cost: .001}
	usdt := banexg.Fee{Currency: "USDT", Cost: .03}
	for _, tc := range []struct {
		name string
		fees []banexg.Fee
		// total is the fee booked to the strategy, offCash the part the venue did not take from USDT
		total, offCash string
	}{
		{"all BNB", []banexg.Fee{bnb, bnb}, "1.3", "1.3"},
		{"mixed", []banexg.Fee{bnb, usdt}, "0.63", "0.6"},
		{"all USDT", []banexg.Fee{usdt, usdt}, "0.06", "0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			s, handle, base, _, config := banexgFixture(t)
			exchange := &bnbSession{fakeBanexgSession: base, open: map[int64]float64{feeMinuteMS: 600, 2 * feeMinuteMS: 700}}
			adapter, err := NewBanexgAdapter(ctx, exchange, config)
			if err != nil {
				t.Fatal(err)
			}
			fundStrategies(t, s)
			order := planOrder(t, s, "o1", 1, ledger.Buy, ledger.EntryIntent, map[string]int64{"a": 4})
			if err := executorFor(s, handle, &fakeExecutionAdapter{}).Send(order.ID, 11); err != nil {
				t.Fatal(err)
			}
			stored, err := s.Order(ctx, order.ID)
			if err != nil {
				t.Fatal(err)
			}
			exchange.query = func(string, string, map[string]any) (*banexg.Order, *errs.Error) {
				raw := feeOrder(stored.ClientID, tc.fees...)
				raw.ID = stored.ExchangeID
				for _, trade := range raw.Trades {
					trade.Order = raw.ID
				}
				return raw, nil
			}
			// the same cumulative report twice (a repeated reconciliation) books the fee once
			for range 2 {
				result, err := adapter.Query(ctx, stored.ClientID, stored.ExchangeID)
				if err != nil {
					t.Fatal(err)
				}
				fill := result.Receipt.Fills[0]
				if fill.Fee.String() != tc.total || fill.OffCash().String() != tc.offCash {
					t.Fatalf("fee %s off cash %s", fill.Fee, fill.OffCash())
				}
				if _, err := s.ApplyFill(ctx, fill); err != nil {
					t.Fatal(err)
				}
			}
			total, off := intentPrice(tc.total), intentPrice(tc.offCash)
			// the venue took only the USDT part of the fee: that is what the settled cash moved by
			venueCash := intentPrice("1000").Sub(total.Sub(off))
			snapshot, err := s.Snapshot(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if !snapshot.AccountSettledCash.Equal(venueCash) || !snapshot.SyntheticStrategyCash["a"].Equal(intentPrice("500").Sub(total)) ||
				!snapshot.UnassignedCash.Equal(off) || !snapshot.ActualPositions[0].Fees.Equal(total) {
				t.Fatalf("cash %s want %s, strategy %s, unassigned %s, fees %s", snapshot.AccountSettledCash, venueCash,
					snapshot.SyntheticStrategyCash["a"], snapshot.UnassignedCash, snapshot.ActualPositions[0].Fees)
			}
			if _, err := s.Reconcile(ctx, store.AccountReconciliation{ID: "r1", AccountCash: venueCash, Positions: map[string]int64{ledgerInstrument().ID: 4}, AtMS: 4 * feeMinuteMS}); err != nil {
				t.Fatalf("reconciliation froze the account: %v", err)
			}
		})
	}
}

// Cumulative reports of a growing order add only the new part of the fee paid in another asset, on both stores, and
// a fee-only correction moves the cash back the same way.
func TestCumulativeOffCashFeeKeepsItsHighwater(t *testing.T) {
	for _, backend := range []string{"SQLite", "MemoryStore"} {
		t.Run(backend, func(t *testing.T) {
			ctx := context.Background()
			s, _, owner, _ := testStore(t)
			fundStrategies(t, s)
			order := planOrder(t, s, "o1", 1, ledger.Buy, ledger.EntryIntent, map[string]int64{"a": 4})
			if err := executorFor(s, owner, &fakeExecutionAdapter{}).Send(order.ID, 11); err != nil {
				t.Fatal(err)
			}
			check := func(id string, steps int64, fee, off string) {
				t.Helper()
				fill := ledger.FillReport{EventID: id, OrderID: order.ID, Steps: steps, Price: intentPrice("100"), Cost: intentPrice("10").Mul(dnum.NewFromInt(steps)),
					Fee: intentPrice(fee), FeeOffCash: ledger.OffCashFee(intentPrice(off)), Cumulative: true, AtMS: 12}
				for range 2 { // replayed reports change nothing
					if _, err := s.ApplyFill(ctx, fill); err != nil {
						t.Fatal(err)
					}
				}
				snapshot, err := s.Snapshot(ctx)
				if err != nil {
					t.Fatal(err)
				}
				want := intentPrice("1000").Sub(intentPrice(fee).Sub(intentPrice(off)))
				if !snapshot.AccountSettledCash.Equal(want) || !snapshot.SyntheticStrategyCash["a"].Equal(intentPrice("500").Sub(intentPrice(fee))) || !snapshot.UnassignedCash.Equal(intentPrice(off)) {
					t.Fatalf("after %s: cash %s want %s, strategy %s, unassigned %s", id, snapshot.AccountSettledCash, want, snapshot.SyntheticStrategyCash["a"], snapshot.UnassignedCash)
				}
			}
			check("f1", 2, "0.6", "0.6")
			check("f2", 4, "0.63", "0.6")
			check("f3", 4, "0.7", "0.65") // fee-only correction
		})
	}
}

func TestBanexgFeeWithoutAPriceIsAnError(t *testing.T) {
	_, _, base, _, config := banexgFixture(t)
	adapter, err := NewBanexgAdapter(context.Background(), &bnbSession{fakeBanexgSession: base}, config)
	if err != nil {
		t.Fatal(err)
	}
	instrument := ledgerInstrument()
	if _, err := adapter.orderFee(context.Background(), feeOrder("c", banexg.Fee{Currency: "BNB", Cost: .001}, banexg.Fee{Currency: "BNB", Cost: .001}), instrument); err == nil || !strings.Contains(err.Error(), "no BNB/USDT price") {
		t.Fatalf("missing price: %v", err)
	}
	// spot: a fee in the bought asset lowers the holding, so it is refused rather than booked as cash
	spot := instrument
	spot.Valuation = "spot"
	if _, err := adapter.settleFee(context.Background(), &banexg.Fee{Currency: "BTC", Cost: .001}, spot, feeMinuteMS); err == nil || !strings.Contains(err.Error(), "traded asset") {
		t.Fatalf("spot base fee: %v", err)
	}
	// a free charge needs no price, a mix without the fills cannot be valued
	free := &banexg.Order{Fee: &banexg.Fee{Currency: "BNB"}}
	if fee, err := adapter.orderFee(context.Background(), free, instrument); err != nil || !fee.total.IsZero() {
		t.Fatalf("zero fee: %v %v", fee, err)
	}
	mixed := &banexg.Order{Filled: .4, LastUpdateTimestamp: feeMinuteMS, Fee: &banexg.Fee{}}
	if _, err := adapter.orderFee(context.Background(), mixed, instrument); err == nil {
		t.Fatal("mixed fee without trades was booked")
	}
}

// A manual order whose commission was paid in BNB is adopted without moving the settled cash by the fee.
func TestBanexgExternalFeeInAnotherAsset(t *testing.T) {
	ctx := context.Background()
	s, _, base, _, config := banexgFixture(t)
	exchange := &bnbSession{fakeBanexgSession: base, open: map[int64]float64{feeMinuteMS: 600, 2 * feeMinuteMS: 700}}
	adapter, err := NewBanexgAdapter(ctx, exchange, config)
	if err != nil {
		t.Fatal(err)
	}
	fundStrategies(t, s)
	exchange.query = func(string, string, map[string]any) (*banexg.Order, *errs.Error) {
		raw := feeOrder("manual-client", banexg.Fee{Currency: "BNB", Cost: .001}, banexg.Fee{Currency: "BNB", Cost: .001})
		raw.ID = "manual-order"
		for _, trade := range raw.Trades {
			trade.Order = raw.ID
		}
		return raw, nil
	}
	events, err := adapter.RecoverExternal(ctx, externalHint())
	if err != nil || len(events) != 2 {
		t.Fatal(events, err)
	}
	for _, event := range events {
		if _, err := s.ApplyExternalPosition(ctx, event); err != nil {
			t.Fatal(err)
		}
	}
	snapshot, err := s.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// a buy of a perpetual moves no cash but its fee, and that fee was not paid in USDT
	if !snapshot.AccountSettledCash.Equal(intentPrice("1000")) || !snapshot.ActualPositions[0].Fees.Equal(intentPrice("1.3")) {
		t.Fatalf("cash %s fees %s", snapshot.AccountSettledCash, snapshot.ActualPositions[0].Fees)
	}
}

type netFailSession struct{ *bnbSession }

func (s netFailSession) FetchOHLCV(string, string, int64, int, map[string]any) ([]*banexg.Kline, *errs.Error) {
	return nil, errs.NewMsg(errs.CodeNetFail, "connection reset")
}

// A price that cannot be read now (the network, or a minute candle the venue has not published yet) leaves the
// account unready and retried, never frozen: the fill is real and its fee can be valued later.
func TestBanexgFeePriceFailureIsTransient(t *testing.T) {
	_, _, base, _, config := banexgFixture(t)
	raw := feeOrder("c", banexg.Fee{Currency: "BNB", Cost: .001}, banexg.Fee{Currency: "BNB", Cost: .001})
	for name, exchange := range map[string]banexg.Venue{
		"network":        netFailSession{&bnbSession{fakeBanexgSession: base}},
		"minute missing": &bnbSession{fakeBanexgSession: base},
	} {
		t.Run(name, func(t *testing.T) {
			adapter, err := NewBanexgAdapter(context.Background(), exchange, config)
			if err != nil {
				t.Fatal(err)
			}
			_, err = adapter.orderFee(context.Background(), raw, ledgerInstrument())
			if err == nil || !account.TransientAccountReadError(err) {
				t.Fatalf("not transient: %v", err)
			}
		})
	}
}
