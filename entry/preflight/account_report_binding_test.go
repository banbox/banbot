package preflight

import (
	"slices"
	"testing"

	"github.com/banbox/banbot/config"
)

// An account bound to one market type of its venue is probed on that type only; an account that names none is
// probed on every declared type of the venue.
func TestPlanAccountChecksFollowsTheAccountMarketType(t *testing.T) {
	check := &config.Config{
		Markets: map[string]*config.MarketConfig{
			"spot": {Venue: "binance", Type: "spot", Profile: "crypto"},
			"perp": {Venue: "binance", Type: "linear", Profile: "crypto"},
		},
		Accounts: map[string]*config.AccountConfig{
			"cash": {Venue: "binance", MarketType: "spot"},
			"fut":  {Venue: "binance", MarketType: "linear"},
			"all":  {Venue: "binance"},
		},
	}
	plans := planAccountChecks(check, []string{"all", "cash", "fut"}, SelectDeclared, AccountsOptions{VenueTypes: func(string) []string { return nil }})
	got := map[string][]string{}
	for _, plan := range plans {
		for _, probe := range plan.probes {
			got[plan.name] = append(got[plan.name], probe.labels...)
		}
		slices.Sort(got[plan.name])
	}
	if !slices.Equal(got["cash"], []string{"spot"}) || !slices.Equal(got["fut"], []string{"perp"}) || !slices.Equal(got["all"], []string{"perp", "spot"}) {
		t.Fatalf("probes = %v", got)
	}
}
