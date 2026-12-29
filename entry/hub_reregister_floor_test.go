package entry

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/dnum"
	hubpkg "github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/venue"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// fundedScaleExchange is the scale fake holding *usdt.
type fundedScaleExchange struct {
	scaleExchange
	usdt *float64
}

func (e fundedScaleExchange) FetchBalance(map[string]interface{}) (*banexg.Balances, *errs.Error) {
	v := *e.usdt
	return &banexg.Balances{Assets: map[string]*banexg.Asset{"USDT": {Code: "USDT", Free: v, Total: v}},
		Free: map[string]float64{"USDT": v}, Used: map[string]float64{}, Total: map[string]float64{"USDT": v}}, nil
}

// The capital floor guards the registration that creates an account's declaration; registering an existing account
// again (after a Hub restart) is not subject to it.
func TestExistingAccountRegistersAgainBelowTheCapitalFloor(t *testing.T) {
	r := newScaleRun(t, "USDT", 8)
	r.key = ledger.AccountKey{VenueSessionIdentity: "binance/linear/prod", Account: "default", SettlementDomain: "USDT"}
	symbol := r.exchange.symbols()[0]
	balance := 10.0
	register := func() (hubpkg.HubAccountBinding, error) {
		d := dnum.RequireFromString
		unit := r.unit(symbol, r.scales())
		c := HubAccountConfig{Exchange: "binance", Credential: accountCheckCredential(), Instruments: []venue.BanexgInstrument{unit},
			Capital: map[ledger.StrategyID]dnum.Dec{"s": d("500")}, AccountCapital: d("500"),
			Risk: ledger.PortfolioRisk{MarginRate: d("0.1"), MaxAccountMargin: d("1000"), MaxVirtualGross: d("10000"), StrategyGrossLimits: map[ledger.StrategyID]dnum.Dec{"s": d("9000")}}}
		body, err := json.Marshal(c)
		if err != nil {
			t.Fatal(err)
		}
		leases := filepath.Join(r.root, "leases")
		if err := os.MkdirAll(leases, 0700); err != nil {
			t.Fatal(err)
		}
		factory := newHubAccountFactoryWith(r.root, leases, true, true,
			func(string, map[string]interface{}) (banexg.Venue, *errs.Error) {
				return fundedScaleExchange{r.exchange, &balance}, nil
			}, nil)
		return factory(context.Background(), hubpkg.HubAccountRegistration{Account: r.key, Env: core.RunEnvProd, Configuration: body})
	}
	// a new account below a third of its declared capital is refused
	if _, err := register(); err == nil || !strings.Contains(err.Error(), "Balance below 1/3") {
		t.Fatalf("a new account below the floor: %v", err)
	}
	balance = 600
	first, err := register()
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Shutdown(); err != nil {
		t.Fatal(err)
	}
	// the same balance registers again
	again, err := register()
	if err != nil {
		t.Fatal(err)
	}
	if err := again.Shutdown(); err != nil {
		t.Fatal(err)
	}
	// far below the floor the floor no longer refuses. Money that left the account outside the ledger is still
	// caught by the cash reconciliation: the account starts frozen, so that nothing trades
	balance = 10
	differs, err := register()
	if err != nil {
		t.Fatalf("below the floor: %v", err)
	}
	borrow := differs.Account.Borrow()
	snapshot, err := borrow.Snapshot(context.Background())
	borrow.Release()
	if err != nil || !snapshot.RiskFrozen {
		t.Fatalf("the differing account is not frozen: %v", err)
	}
	if err := differs.Shutdown(); err != nil {
		t.Fatal(err)
	}
}
