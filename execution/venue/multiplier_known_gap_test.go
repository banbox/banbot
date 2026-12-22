package venue

import (
	"testing"

	"github.com/banbox/banexg"
)

// Known gap, left for a decision: banexg reports and accepts amounts of crypto linear contracts in base-asset
// units (banexg.SizeMul converts to venue contracts), while the ledger instrument takes Market.ContractSize as
// its multiplier, so venues whose ContractSize is not 1 (OKX, Gate, ...) are valued at ContractSize times the
// real notional. Remove the Skip to reproduce.
func TestCryptoLinearContractSizeIsNotAMultiplier(t *testing.T) {
	t.Skip("known gap: crypto linear ContractSize is applied on top of base-unit amounts")
	market := &banexg.Market{ID: "BTC-USDT-SWAP", Symbol: "BTC/USDT:USDT", Contract: true, Linear: true, Swap: true, Settle: "USDT",
		ContractSize: 0.01, Precision: &banexg.Precision{Amount: 0.01, ModeAmount: banexg.PrecModeTickSize, Price: 0.1, ModePrice: banexg.PrecModeTickSize}}
	if banexg.SizeMul(market) != 0.01 {
		t.Fatal("fixture: the adapter converts base units to contracts of 0.01")
	}
	instrument, err := InstrumentFromBanexgMarket("okx-btc", market, &banexg.Currency{ID: "USDT", Code: "USDT", Precision: 8, PrecMode: banexg.PrecModeDecimalPlace}, testBanexgRules("crypto"))
	if err != nil {
		t.Fatal(err)
	}
	// 100 steps of 0.01 = 1 BTC, the unit banexg.CreateOrder is given
	if got := instrument.Notional(100, intentPrice("100000")); !got.Equal(intentPrice("100000")) {
		t.Fatalf("notional of 1 BTC at 100000 = %s", got)
	}
}
