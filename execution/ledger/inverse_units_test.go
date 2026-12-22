package ledger

import (
	"math/rand"
	"testing"

	"github.com/banbox/banbot/execution/dnum"
)

func dec(s string) dnum.Dec { return dnum.RequireFromString(s) }

// inverseBTC is a coin-margined BTC perpetual: 1 contract = 100 USD, step 1 contract, settled in BTC (8 decimals).
func inverseBTC() Instrument {
	return Instrument{ID: "BTCUSD", Version: "v1", Valuation: ValuationInversePerpetual, SettlementCurrency: "BTC",
		QuantityStep: dec("1"), ContractSize: dec("100"), PriceTick: dec("0.1"), MoneyScale: 8, MinSteps: 1}
}

// Hand computed: 1 contract at 50000 = 100/50000 = 0.002 BTC.
func TestInverseInstrumentUnits(t *testing.T) {
	i := inverseBTC()
	price := dec("50000")
	if got := i.Notional(10, price); !got.Equal(dec("0.02")) { // 1000 USD / 50000
		t.Fatal("notional", got)
	}
	// 0.0225 BTC buys 0.0225 x 50000 / 100 = 11.25 -> 11 contracts
	if n, err := i.StepsForValue(dec("0.0225"), price); err != nil || n != 11 {
		t.Fatal("steps", n, err)
	}
	// 5 contracts at 40000 (0.0125 BTC) + 5 at 50000 (0.01 BTC) = 0.0225 BTC; average = 1000 USD / 0.0225 BTC
	// = 44444.444...: the harmonic mean, not the arithmetic 45000
	avg := i.AveragePrice(10, dec("0.0225"))
	if avg.Round(4).String() != "44444.4444" {
		t.Fatal("average", avg)
	}
	// long: basis - value = 0.0225 - 0.02 = +0.0025 BTC at 50000; short the opposite
	if got := i.OpenPnL(true, 10, avg, price); !got.Equal(dec("0.0025")) {
		t.Fatal("long pnl", got)
	}
	if got := i.OpenPnL(false, 10, avg, price); !got.Equal(dec("-0.0025")) {
		t.Fatal("short pnl", got)
	}
	// margin at 10%: 0.02 BTC x 0.1 = 0.002 BTC
	if got := i.Collateral(10, price, dec("0.1")); !got.Equal(dec("0.002")) {
		t.Fatal("margin", got)
	}
	// exceeds: 10 contracts at 50000 are 0.02 BTC
	if !i.NotionalExceeds(10, price, dec("0.0199")) || i.NotionalExceeds(10, price, dec("0.02")) {
		t.Fatal("limit comparison")
	}
	// minimum notional is the face value in USD: 1 contract = 100 USD, whatever the price
	i.MinNotional = dec("100")
	if i.BelowMinNotional(1, price) || !i.BelowMinNotional(0, price) {
		t.Fatal("minimum notional")
	}
	i.MinNotional = dec("101")
	if !i.BelowMinNotional(1, price) {
		t.Fatal("minimum notional above one contract")
	}
}

// Linear values must be the same decimal arithmetic as before.
func TestLinearInstrumentUnitsUnchanged(t *testing.T) {
	i := Instrument{ID: "BTCUSDT", Version: "v1", Valuation: ValuationLinearPerpetual, QuantityStep: dec("0.001"), ContractSize: dec("1"), MoneyScale: 8, MinNotional: dec("5")}
	price := dec("50000.1")
	if got := i.AveragePrice(3, dec("150.0003")); !got.Equal(price) {
		t.Fatal(got)
	}
	// 100 / (0.001 x 50000.1) = 1.999996 -> 1 step
	if n, err := i.StepsForValue(dec("100"), price); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	if !i.NotionalExceeds(2, price, dec("100")) || i.NotionalExceeds(2, price, dec("100.0002")) {
		t.Fatal("limit comparison")
	}
	if got := i.OpenPnL(false, 3, price, dec("49000.1")); !got.Equal(dec("3")) {
		t.Fatal(got)
	}
	if !i.BelowMinNotional(0, price) || i.BelowMinNotional(1, price) {
		t.Fatal("minimum notional")
	}
}

// Protection distances of an inverse lot are measured from the harmonic average entry price. A long that bought
// 5 contracts at 40000 and 5 at 50000 (0.0225 BTC) entered at 44444.44...: a stop 4444.44 below it is 40000, not
// 40555.56 (below the arithmetic average 45000).
func TestInverseProtectionUsesHarmonicEntry(t *testing.T) {
	i := inverseBTC()
	o := &PendingOrder{Lot: "lot", Strategy: "s", Entry: EligibleIntent{State: Filled}}
	spec := PositionProtection{Kind: StopLossProtection, Distance: dec("4444.4444444444444444")}
	account := AccountKey{VenueSessionIdentity: "v", Account: "a", SettlementDomain: "BTC"}
	if _, _, err := o.AdvanceProtection(account, i, []PositionProtection{spec}, 10, dec("0.0225"), dec("45000"), 10, 1); err != nil {
		t.Fatal(err)
	}
	if got := o.ProtectionLevels[string(StopLossProtection)].Round(4).String(); got != "40000" {
		t.Fatal("stop level", got)
	}
}

// The single-entry helpers must give, for every linear and spot instrument, exactly the decimal results of the
// expressions the call sites used before (units = steps x quantity step x contract size).
func TestLinearHelpersMatchPreviousExpressions(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	random := func() dnum.Dec { return dnum.New(1+rng.Int63n(1_000_000), int32(-rng.Intn(7))) }
	for n := range 5000 {
		i := Instrument{Valuation: []string{ValuationLinearPerpetual, ValuationLinearFuture, ValuationSpot}[n%3],
			QuantityStep: random(), ContractSize: random(), MinNotional: random(), MoneyScale: 8}
		steps, price, value, mark := 1+rng.Int63n(1_000_000), random(), random(), random()
		step := i.QuantityStep.Mul(i.ContractSize)
		units := dnum.NewFromInt(steps).Mul(i.QuantityStep).Mul(i.ContractSize)
		unitNotional := step.Mul(price)
		if got := i.AveragePrice(steps, value); got != value.Div(units) {
			t.Fatal("average", got, value.Div(units))
		}
		quotient, _ := value.QuoRem(unitNotional, 0)
		want, wantErr := QuantitySteps(quotient, dnum.NewFromInt(1))
		if got, err := i.StepsForValue(value, price); got != want || (err == nil) != (wantErr == nil) {
			t.Fatal("steps", got, want, err, wantErr)
		}
		if i.NotionalExceeds(steps, price, value) != unitNotional.Mul(dnum.NewFromInt(steps)).GreaterThan(value) {
			t.Fatal("limit", steps, price, value)
		}
		if i.BelowMinNotional(steps, price) != units.Mul(price).LessThan(i.MinNotional) {
			t.Fatal("minimum", steps, price)
		}
		pnl := units.Mul(mark.Sub(price))
		if !i.OpenPnL(true, steps, price, mark).Equal(pnl) || !i.OpenPnL(false, steps, price, mark).Equal(pnl.Neg()) {
			t.Fatal("pnl", steps, price, mark)
		}
	}
}
