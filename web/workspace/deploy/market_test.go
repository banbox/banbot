package deploy

import (
	"errors"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banexg"
)

func labelsOf(refs []MarketRef) []string {
	out := make([]string, len(refs))
	for i, ref := range refs {
		out[i] = ref.Label
	}
	return out
}

// A managed paper deployment runs every market of the configuration, each with a market type and a trade venue,
// whatever its market type; the preflight, not this selection, decides whether the Hub can serve it.
func TestDeployMarketsAcceptsAnyMarketTypeWithTradeVenue(t *testing.T) {
	for _, kind := range []string{banexg.MarketLinear, banexg.MarketInverse, banexg.MarketSpot} {
		root := &config.Config{Markets: map[string]*config.MarketConfig{"m": {Type: kind, Venue: "binance"}}}
		if refs := DeployMarkets(root); len(refs) != 1 || refs[0].Label != "m" {
			t.Fatalf("%s market refused", kind)
		}
	}
	two := &config.Config{Markets: map[string]*config.MarketConfig{"b": {Type: "spot", Venue: "x"}, "a": {Type: "linear", Venue: "y"}}}
	if got := labelsOf(DeployMarkets(two)); len(got) != 2 || got[0] != "a" || got[1] != "b" {
		t.Fatalf("several markets are listed by label: %v", got)
	}
	for name, root := range map[string]*config.Config{
		"nil":       nil,
		"none":      {},
		"no venue":  {Markets: map[string]*config.MarketConfig{"a": {Type: "spot"}}},
		"no type":   {Markets: map[string]*config.MarketConfig{"a": {Venue: "x"}}},
		"nil entry": {Markets: map[string]*config.MarketConfig{"a": nil}},
		"one bad":   {Markets: map[string]*config.MarketConfig{"a": {Type: "spot", Venue: "x"}, "b": {Venue: "x"}}},
	} {
		if refs := DeployMarkets(root); refs != nil {
			t.Fatalf("%s accepted", name)
		}
	}
	root := &config.Config{Markets: map[string]*config.MarketConfig{"a": {Type: "spot", Venue: "tushare", Broker: "tiger"}}}
	if refs := DeployMarkets(root); len(refs) != 1 || refs[0].Venue() != "tiger" {
		t.Fatal("the broker is the trade venue")
	}
}

func TestPlanMarketsAssignsOnePaperAccountPerVenue(t *testing.T) {
	root := &config.Config{
		Markets: map[string]*config.MarketConfig{
			"crypto": {Type: "linear", Venue: "binance"},
			"stocks": {Type: "spot", Venue: "alpaca"},
			"more":   {Type: "linear", Venue: "binance"},
		},
		Accounts: map[string]*config.AccountConfig{"pa": {}, "pb": {Venue: "alpaca"}},
	}
	plan, err := PlanMarkets(root, Request{Account: "pa", Accounts: map[string]string{"stocks": "pb"}})
	if err != nil || len(plan.Markets) != 3 || len(plan.Accounts) != 2 || plan.AccountOf("more") != "pa" || plan.AccountOf("stocks") != "pb" ||
		plan.venueOf("pb") != "alpaca" {
		t.Fatalf("plan = %+v, %v", plan, err)
	}
	for name, request := range map[string]Request{
		"one account for two venues": {Account: "pa"},
		"unknown market label":       {Account: "pa", Accounts: map[string]string{"nope": "pb"}},
		"bad account name":           {Account: "pa", Accounts: map[string]string{"stocks": "../x"}},
		"venue split over accounts":  {Account: "pa", Accounts: map[string]string{"stocks": "pb", "more": "pb"}},
		"account bound to a venue":   {Account: "pa", Accounts: map[string]string{"crypto": "pb", "stocks": "pb", "more": "pb"}},
	} {
		if _, err := PlanMarkets(root, request); !errors.Is(err, errMarketAccounts) {
			t.Errorf("%s: %v, want the market-account refusal", name, err)
		}
	}
	// spot and linear markets of one venue are two venue sessions: one account cannot drive both
	mixed := &config.Config{Markets: map[string]*config.MarketConfig{"spot": {Type: "spot", Venue: "binance"}, "perp": {Type: "linear", Venue: "binance"}}}
	if _, err := PlanMarkets(mixed, Request{Account: "pa"}); !errors.Is(err, errMarketAccounts) {
		t.Errorf("one venue, two market types, one account: %v, want the market-account refusal", err)
	}
	single := &config.Config{Markets: map[string]*config.MarketConfig{"m": {Type: "spot", Venue: "x"}}}
	if plan, err := PlanMarkets(single, Request{Account: "p"}); err != nil || len(plan.Accounts) != 1 || plan.Markets[0].Account != "p" {
		t.Fatalf("single market plan = %+v, %v", plan, err)
	}
	if _, err := PlanMarkets(&config.Config{}, Request{Account: "p"}); err == nil {
		t.Fatal("no market planned")
	}
}

func TestSplitExecutionKeepsSharedKeysGlobal(t *testing.T) {
	common, overrides := splitExecution(map[string]map[string]any{
		"a": {"hub_socket": "/h", "store": "/a"},
		"b": {"hub_socket": "/h", "store": "/b"},
	})
	if common["hub_socket"] != "/h" || len(common) != 1 || overrides["a"]["store"] != "/a" || overrides["b"]["store"] != "/b" {
		t.Fatalf("common %v overrides %v", common, overrides)
	}
	one, none := splitExecution(map[string]map[string]any{"a": {"x": 1}})
	if one["x"] != 1 || len(none) != 0 {
		t.Fatalf("a single account keeps all keys global: %v %v", one, none)
	}
}
