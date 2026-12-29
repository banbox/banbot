package entry

import (
	"testing"

	"github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/venue"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/market/rule/profile"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
)

// The size of an order computed from a stake, for markets as banexg describes them (values of the recorded
// metadata in execution/venue/testdata/contract_units). banexg takes the amount in base units and converts to
// venue contracts, so
//
//	OKX BTC/USDT swap (ctVal 0.01, lotSz 0.01):  600 USDT / 60000 = 0.01 BTC  = 1 contract
//	Gate BTC_USDT (quanto_multiplier 0.0001):    600 USDT / 60000 = 0.01 BTC  = 100 contracts
//	OKX DOGE/USDT swap (ctVal 1000, lotSz 0.01): 600 USDT / 0.1   = 6000 DOGE = 6 contracts
func TestStakeSizesLinearContractsInVenueValue(t *testing.T) {
	cases := []struct {
		name                     string
		contractSize, amountStep float64
		price, amount            float64 // entry price, expected base-unit order quantity
	}{
		{"okx BTC", 0.01, 0.0001, 60000, 0.01},
		{"gate BTC", 0.0001, 0.0001, 60000, 0.01},
		{"okx DOGE", 1000, 10, 0.1, 6000},
		{"binance BTC (control)", 1, 0.001, 60000, 0.01},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			market := &banexg.Market{ID: "x", Symbol: "X/USDT:USDT", Base: "X", Quote: "USDT", Settle: "USDT", Type: banexg.MarketLinear,
				Swap: true, Contract: true, Linear: true, Active: true, ContractSize: c.contractSize,
				Precision: &banexg.Precision{Amount: c.amountStep, ModeAmount: banexg.PrecModeTickSize, Price: 0.00001, ModePrice: banexg.PrecModeTickSize}}
			instrument, err := venue.InstrumentFromBanexgMarket("x", market, &banexg.Currency{Code: "USDT", Precision: 8, PrecMode: banexg.PrecModeDecimalPlace},
				venue.BanexgRules{Venue: "okx", Resolve: func(spec *rule.Spec) (*rule.RuleSet, error) {
					resolver, err := profile.NewResolver()
					if err != nil {
						return nil, err
					}
					return resolver.Resolve("crypto", spec)
				}})
			if err != nil {
				t.Fatal(err)
			}
			ctx := orders.IntentBridgeContext{Account: ledger.AccountKey{VenueSessionIdentity: "paper", Account: "account", SettlementDomain: "USDT"}, Strategy: "s", StrategyName: "s", Lot: "l", Intent: "i", Instrument: "x",
				QuantityStep: instrument.QuantityStep, ContractSize: instrument.ContractSize, ReferencePrice: dnum.NewFromFloat(c.price),
				StrategyNAV: dnum.NewFromInt(6000), StakeNAVFraction: dnum.RequireFromString("0.1"), MaxNotional: dnum.NewFromInt(600), NowMS: 10, Bar: 5}
			got, err := orders.BridgeEntryReq(ctx, &strat.EnterReq{Tag: "t"})
			if err != nil {
				t.Fatal(err)
			}
			amount := dnum.NewFromInt(got.Intent.QuantitySteps).Mul(instrument.QuantityStep)
			if !amount.Equal(dnum.NewFromFloat(c.amount)) {
				t.Errorf("a 600 USDT stake sends %s base units to the venue, want %v (%s times the stake)", amount, c.amount,
					amount.Div(dnum.NewFromFloat(c.amount)))
			}
		})
	}
}

// A 0.05 BTC stake on OKX BTC/USD (100 USD contracts, step 0.1) at 60000 is 30 contracts: an inverse contract is
// sized as budget x price / face value.
func TestStakeSizesInverseContracts(t *testing.T) {
	ctx := orders.IntentBridgeContext{Account: ledger.AccountKey{VenueSessionIdentity: "paper", Account: "account", SettlementDomain: "BTC"}, Strategy: "s", StrategyName: "s", Lot: "l", Intent: "i", Instrument: "x",
		QuantityStep: dnum.RequireFromString("0.1"), ContractSize: dnum.NewFromInt(100), Valuation: ledger.ValuationInversePerpetual, ReferencePrice: dnum.NewFromInt(60000),
		StrategyNAV: dnum.RequireFromString("0.5"), StakeNAVFraction: dnum.RequireFromString("0.1"), MaxNotional: dnum.RequireFromString("0.05"), NowMS: 10, Bar: 5}
	got, err := orders.BridgeEntryReq(ctx, &strat.EnterReq{Tag: "t"})
	if err != nil || got.Intent.QuantitySteps != 300 {
		t.Fatal(got, err)
	}
}
