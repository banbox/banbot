package venue

import (
	"context"
	"errors"
	"testing"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	storepkg "github.com/banbox/banbot/execution/store"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// swapMarket is a linear swap as banexg reports it: amounts, step and minimum in base units, ContractSize the
// venue's base units per contract.
func swapMarket(contractSize, step float64) *banexg.Market {
	return &banexg.Market{ID: "BTC-USDT-SWAP", Symbol: "BTC/USDT:USDT", Contract: true, Linear: true, Swap: true, Settle: "USDT",
		ContractSize: contractSize, Precision: &banexg.Precision{Amount: step, ModeAmount: banexg.PrecModeTickSize, Price: 0.01, ModePrice: banexg.PrecModeTickSize},
		Limits: banexg.MarketLimits{Amount: banexg.LimitRange{Min: step}}}
}

func swapInstrument(t *testing.T, market *banexg.Market) ledger.Instrument {
	t.Helper()
	instrument, err := InstrumentFromBanexgMarket("BTC", market, &banexg.Currency{ID: "USDT", Code: "USDT", Precision: 8, PrecMode: banexg.PrecModeDecimalPlace}, testBanexgRules("crypto"))
	if err != nil {
		t.Fatal(err)
	}
	return instrument
}

func TestCryptoLinearContractSizeIsNotAMultiplier(t *testing.T) {
	market := swapMarket(0.01, 0.0001)
	if banexg.SizeMul(market) != 0.01 {
		t.Fatal("fixture: the adapter converts base units to contracts of 0.01")
	}
	instrument := swapInstrument(t, market)
	// 10000 steps of 0.0001 = 1 BTC, the unit banexg.CreateOrder is given
	if got := instrument.Notional(10000, intentPrice("100000")); !got.Equal(intentPrice("100000")) {
		t.Fatalf("notional of 1 BTC at 100000 = %s", got)
	}
}

// The amount the adapter hands banexg for a money target, the cost it books for the fill and the paper fill of
// the same order are all the target's: no venue contract size is applied on top of base units.
func TestSizedOrderSendsBaseUnitsAndBooksItsMoney(t *testing.T) {
	for name, c := range map[string]struct {
		size, step, price, amount float64
	}{
		"okx btc 0.01":    {0.01, 0.0001, 100000, 0.004},
		"mexc btc 0.0001": {0.0001, 0.0001, 100000, 0.004},
		"doge 1000":       {1000, 10, 0.05, 8000},
	} {
		t.Run(name, func(t *testing.T) {
			instrument := swapInstrument(t, swapMarket(c.size, c.step))
			target, price := intentPrice("400"), intentPrice("100000")
			if c.price < 1 {
				price = intentPrice("0.05")
			}
			steps := target.Div(instrument.Notional(1, price)).IntPart()
			order := ledger.OrderIntent{ID: "x", Instrument: instrument, Side: ledger.Buy, Steps: steps,
				Observation: ledger.ExecutionObservation{Price: price, AtMS: 10}, SubmitAtMS: 11}

			_, _, exchange, _, config := banexgFixture(t)
			config.Instruments = []BanexgInstrument{{Symbol: "BTC/USDT:USDT", Instrument: instrument}}
			adapter, err := NewBanexgAdapter(context.Background(), exchange, config)
			if err != nil {
				t.Fatal(err)
			}
			sent := 0.0
			exchange.create = func(_, _, _ string, amount, _ float64, _ map[string]any) (*banexg.Order, *errs.Error) {
				sent = amount
				return &banexg.Order{ID: "v", Status: banexg.OdStatusOpen}, nil
			}
			_, _ = adapter.Submit(context.Background(), order, "c1")
			if sent != c.amount {
				t.Fatalf("sent amount %v, want %v", sent, c.amount)
			}
			// banexg reports Cost = Filled x Average
			if booked := venueNotional(target, price, steps, instrument); !booked.Equal(target) {
				t.Fatalf("booked %s for a cost of %s", booked, target)
			}

			paper, err := NewPaperAdapter(intentPrice("1000"), intentPrice("0"), intentPrice("0"))
			if err != nil {
				t.Fatal(err)
			}
			if _, err = paper.Submit(context.Background(), order, "c2"); err != nil {
				t.Fatal(err)
			}
			filled, err := paper.Query(context.Background(), "c2", "")
			cost := dnum.Zero
			var units int64
			for _, fill := range filled.Receipt.Fills {
				cost, units = cost.Add(fill.Cost), units+fill.Steps
			}
			if err != nil || units != steps || !cost.Equal(target) {
				t.Fatal("paper fill", filled, err)
			}
		})
	}
}

// A durable store booked while the contract size was applied on top of base units is refused: its steps are
// right, its money is off by that size. A store booked with the current units opens.
func TestStoreBookedWithContractSizeUnitsIsRefused(t *testing.T) {
	current := swapInstrument(t, swapMarket(0.01, 0.1))
	for _, size := range []string{"0.01", "1"} {
		t.Run(size, func(t *testing.T) {
			s, _, h, _ := testStore(t)
			old := ledgerInstrument()
			old.ContractSize = intentPrice(size)
			order := ledger.OrderIntent{ID: "o", PlanID: "plan-o", Instrument: old, Side: ledger.Buy, Steps: 10,
				Observation: ledger.ExecutionObservation{Price: intentPrice("100"), AtMS: 10, ValidUntilMS: 1000, Bar: 5},
				Allocations: []ledger.FillAllocation{{ID: "a", IntentID: "o-a", Strategy: "a", Lot: "lot-a", Side: ledger.Buy, Kind: ledger.EntryIntent, Steps: 10}}}
			plan := ledger.Plan{ID: "plan-o", Sequence: 1, DecisionMS: 10, ExpiresMS: 1000, Intents: []ledger.EligibleIntent{{ID: "o-a", Account: s.Key, Strategy: "a", Lot: "lot-a", Instrument: "BTC", Kind: ledger.EntryIntent, Side: ledger.Buy, QuantitySteps: 10, State: ledger.Eligible, Conditions: ledger.IntentConditions{CreatedBar: 5}}}}
			if err := s.SavePlan(context.Background(), plan); err != nil {
				t.Fatal(err)
			}
			if err := s.PrepareOrder(context.Background(), order, 10); err != nil {
				t.Fatal(err)
			}
			check := func(stage string) {
				t.Helper()
				err := s.CheckUnitMultipliers(context.Background(), []ledger.Instrument{current})
				if refused := errors.Is(err, storepkg.ErrContractSizeUnits); refused != (size != "1") || !refused && err != nil {
					t.Fatalf("%s, stored contract size %s: %v", stage, size, err)
				}
			}
			check("order in flight")
			paper, err := NewPaperAdapter(intentPrice("1000"), intentPrice("0"), intentPrice("0"))
			if err != nil {
				t.Fatal(err)
			}
			owner := &account.OwnerExecutor{Store: s, Handle: h, Token: h.Token(), Adapter: paper}
			if err := owner.Send(order.ID, 11); err != nil {
				t.Fatal(err)
			}
			if err := owner.Recover(order.ID); err != nil {
				t.Fatal(err)
			}
			check("filled position")
		})
	}
}
