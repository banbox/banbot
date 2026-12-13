package store

import (
	"github.com/banbox/banbot/execution/ledger"
)

func SameAccountInstrument(a, b ledger.Instrument) bool {
	return a.ID == b.ID && a.Version == b.Version && a.Valuation == b.Valuation && a.SettlementCurrency == b.SettlementCurrency && a.MoneyScale == b.MoneyScale && a.MinSteps == b.MinSteps && a.QuantityStep.Equal(b.QuantityStep) && a.ContractSize.Equal(b.ContractSize) && a.PriceTick.Equal(b.PriceTick) && a.MinNotional.Equal(b.MinNotional)
}
