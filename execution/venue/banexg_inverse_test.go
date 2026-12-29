package venue

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banexg"
)

// A real account on a coin-margined contract starts; settlement currency, average price and trade cost are still
// enforced.
func TestBanexgInverseRealAccount(t *testing.T) {
	_, _, exchange, transport, config := banexgFixture(t)
	inst := ledgerInstrument()
	inst.Valuation, inst.SettlementCurrency = ledger.ValuationInversePerpetual, "BTC"
	inst.QuantityStep, inst.ContractSize = intentPrice("1"), intentPrice("100")
	config.Store = nil
	config.Instruments = []BanexgInstrument{{Symbol: "BTC/USD:BTC", Instrument: inst}}

	var unsupported *ledger.UnsupportedError
	if _, err := NewBanexgAdapter(context.Background(), exchange, config); !errors.As(err, &unsupported) {
		t.Fatalf("a BTC-settled contract on a USDT account: %v", err)
	}
	config.Account.SettlementDomain = "BTC"
	proof := transport.proof
	proof.Account = config.Account
	config.Transport = &verifiedTestTransport{proof: proof}
	adapter, err := NewBanexgAdapter(context.Background(), exchange, config)
	if err != nil {
		t.Fatal(err)
	}

	order := ledger.StoredOrder{ClientID: "client", Intent: ledger.OrderIntent{ID: "order", Instrument: inst, Side: ledger.Buy, Steps: 10}}
	raw := &banexg.Order{ID: "venue", ClientOrderID: "client", Symbol: "BTC/USD:BTC", Side: banexg.OdSideBuy, Amount: 10, Filled: 10, Cost: 1000,
		Fee: &banexg.Fee{Currency: "BTC", Cost: 0.00001}, Status: banexg.OdStatusFilled, LastUpdateTimestamp: 12}
	if _, err := adapter.orderSnapshot(context.Background(), raw, order); err == nil || !strings.Contains(err.Error(), "inverse fill lacks its average price") {
		t.Fatal("inverse fill without an average price was booked", err)
	}
	raw.Average = 50000
	result, err := adapter.orderSnapshot(context.Background(), raw, order)
	if err != nil || len(result.Receipt.Fills) != 1 || !result.Receipt.Fills[0].Cost.Equal(intentPrice("0.02")) || !result.Receipt.Fills[0].Price.Equal(intentPrice("50000")) {
		t.Fatal(result, err)
	}

	// an inverse trade's Cost is its face value: anything else does not match the contract units
	raw.Trades = []*banexg.Trade{{ID: "t1", Order: "venue", Symbol: raw.Symbol, Side: raw.Side, Amount: 10, Price: 50000, Cost: 500000,
		Timestamp: 12, Fee: &banexg.Fee{Currency: "BTC", Cost: 0.00001}}}
	if _, err := adapter.externalTradeEvents(context.Background(), raw, inst, externalTotals{filled: 10}); err == nil || !strings.Contains(err.Error(), "does not match exact units") {
		t.Fatal("a trade cost outside the contract units was accepted", err)
	}
}
