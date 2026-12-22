package entry

import (
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/factor/runner"
)

// Coin-margined amounts are not FX converted by the time-series owner, so base_currency must be the settlement
// currency; a linear account keeps any pegged base.
func TestTimeSeriesInverseNeedsSettlementBase(t *testing.T) {
	account := func(valuation string) *runner.Config {
		c := &runner.Config{}
		c.AccountID, c.InitialNAV, c.Manifest.Currency = "default", 1, "BTC"
		c.Execution.Instruments = map[int32]ledger.Instrument{1: {ID: "BTC/USD:BTC", Valuation: valuation}}
		return c
	}
	cfg := &config.Config{BaseCurrency: "USD", Env: "dry_run"}
	if err := completeTimeSeriesAccount(cfg, account(ledger.ValuationInversePerpetual)); err == nil || !strings.Contains(err.Error(), "base_currency: BTC") {
		t.Fatal(err)
	}
	cfg.BaseCurrency = "BTC"
	if err := completeTimeSeriesAccount(cfg, account(ledger.ValuationInversePerpetual)); err != nil {
		t.Fatal(err)
	}
	cfg.BaseCurrency = "USD"
	if err := completeTimeSeriesAccount(cfg, account(ledger.ValuationLinearPerpetual)); err != nil {
		t.Fatal(err)
	}
}
