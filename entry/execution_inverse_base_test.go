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

// validate-config and the start refuse the same declaration before any venue is contacted.
func TestTimeSeriesInverseBaseStaticCheck(t *testing.T) {
	d := &tsExecutionDecl{Account: "default", Instruments: []tsInstrument{{SID: 1, ID: "BTC/USD:BTC", Derived: true}}}
	d.Execution.Instruments = map[int32]ledger.Instrument{1: {ID: "BTC/USD:BTC"}}
	if !d.holdsInverse() {
		t.Fatal("coin-settled symbol not recognised")
	}
	for _, symbol := range []string{"BTC/USDT:USDT", "BTC/USDT", "AAPL"} {
		d.Instruments[0].ID, d.Execution.Instruments[1] = symbol, ledger.Instrument{ID: symbol}
		if d.holdsInverse() {
			t.Fatal("linear or spot symbol taken as inverse", symbol)
		}
	}
	var issues []string
	d.Instruments[0].ID, d.Execution.Instruments[1] = "BTC/USD:BTC", ledger.Instrument{ID: "BTC/USD:BTC"}
	d.resolveCapital(&config.Config{BaseCurrency: "USD", WalletAmounts: map[string]float64{"BTC": 1}}, "default",
		func(code, field, format string, args ...any) { issues = append(issues, code+" "+field) })
	if len(issues) != 1 || issues[0] != CodeExecutionSettlementAmbiguous+" base_currency" {
		t.Fatal(issues)
	}
}
