package account

import (
	"context"
	"testing"
	"time"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/internal/botstatus"
)

type lateFeeAdapter struct {
	ledger.ExecutionAdapter
	fees LateFees
}

func (a *lateFeeAdapter) LateFees(context.Context) LateFees { return a.fees }

// However many fills wait for their fee, the allowance stops at the cap; the condition carries the amounts and
// goes once the fees are read.
func TestLateFeeAllowanceIsCappedAndReported(t *testing.T) {
	one := dnum.RequireFromString("100")
	adapter := &lateFeeAdapter{}
	sum := dnum.Zero
	for range 100 {
		sum = sum.Add(one)
	}
	owner, err := (&AccountRegistry{}).Acquire(ledger.AccountKey{VenueSessionIdentity: "v", Account: "fees", SettlementDomain: "USDT"})
	if err != nil {
		t.Fatal(err)
	}
	s := &SharedAccount{Owner: owner, Executor: &OwnerExecutor{Adapter: adapter}}
	adapter.fees = LateFees{Allowance: sum, Orders: 100, SinceMS: time.Now().Add(-time.Hour).UnixMilli()}
	cash := dnum.RequireFromString("10000")
	for _, c := range []struct {
		ratio float64
		want  string
	}{{0, "20"}, {0.01, "100"}, {-1, "0"}, {1, "10000"}} {
		s.Opts.LateFeeCap = c.ratio
		fees, limit, err := s.lateFeeAllowance(context.Background(), cash)
		if err != nil || !fees.Allowance.Equal(dnum.RequireFromString(c.want)) || !limit.Equal(dnum.RequireFromString(c.want)) {
			t.Fatalf("cap %v: allowance %s limit %s %v", c.ratio, fees.Allowance, limit, err)
		}
	}
	open := func() map[string]any {
		for _, c := range botstatus.Conditions() {
			if c.Code == botstatus.FeePending && c.Key == "fees@v/USDT" && c.ResolvedMS == 0 {
				return c.Params
			}
		}
		return nil
	}
	s.reportLateFees(adapter.fees, dnum.RequireFromString("20"), dnum.RequireFromString("3"), true)
	params := open()
	if params == nil || params["allowance"] != "10000" && params["allowance"] != sum.String() || params["shortfall"] != "3" || params["cap"] != "20" || params["orders"] != 100 || params["age_ms"].(int64) < 3_500_000 {
		t.Fatalf("condition = %v", params)
	}
	// a refused reconciliation leaves the condition to its own failure report
	s.reportLateFees(adapter.fees, dnum.RequireFromString("20"), dnum.RequireFromString("30"), false)
	s.reportLateFees(LateFees{}, dnum.Zero, dnum.Zero, true)
	if open() != nil {
		t.Fatal("condition still open after the fees were read")
	}
}
