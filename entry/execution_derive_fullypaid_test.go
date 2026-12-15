package entry

import (
	"testing"

	"github.com/banbox/banbot/config"
)

func fullyPaidSpec(t *testing.T, accountType, extra string) *config.Spec {
	t.Helper()
	spec, err := config.LoadSpec(liveLoad(&config.LoadOptions{NoDefault: true, DataDir: t.TempDir(), ConfigData: "env: dry_run\nbase_currency: USDT\n" +
		"markets: {spot: {venue: binance, type: spot, profile: crypto}, perp: {venue: binance, type: linear, profile: crypto}, mrg: {venue: binance, type: margin, profile: crypto}}\n" +
		"accounts: {cash: {market_type: " + accountType + ", wallet_amounts: {USDT: 400}}, fut: {market_type: linear, wallet_amounts: {USDT: 400}}}\n" +
		"pairs: ['BTC/USDT', 'BTC/USDT:USDT']\nwallet_amounts: {USDT: 1000}\n" + extra}), false)
	if err != nil {
		t.Fatal(err)
	}
	return spec
}

// The root `leverage` applies to the contract account only: a spot account cannot borrow, so it derives leverage 1,
// margin_rate 1 and gross limits equal to its capital, and execution[] says the declared leverage does not apply.
func TestRootLeverageDoesNotApplyToSpotAccount(t *testing.T) {
	spec := fullyPaidSpec(t, "spot", "leverage: 2\n")
	cash, issues := resolveTSExecution(spec, spec.View(), "cash")
	if len(issues) != 0 {
		t.Fatalf("issues: %+v", issues)
	}
	e := cash.Execution
	if !cash.FullyPaid || cash.Leverage != 1 || e.MarginRate.String() != "1" || e.MaxAccountMargin.String() != "400" || e.MaxVirtualGross.String() != "400" || e.StrategyGrossLimit.String() != "400" ||
		cash.Sources["leverage"] != SourceNotApplicable {
		t.Fatalf("spot account: %+v sources %v", cash, cash.Sources)
	}
	fut, issues := resolveTSExecution(spec, spec.View(), "fut")
	if len(issues) != 0 || fut.FullyPaid || fut.Leverage != 2 || fut.Execution.MaxVirtualGross.String() != "800" || fut.Sources["leverage"] != SourceConfig {
		t.Fatalf("contract account: %+v %+v", fut, issues)
	}
	out := liveExecution(spec, spec.View(), RunPlan{Topology: TopologyHub}, cash)
	if !out.FullyPaid || out.Leverage != 1 || out.Sources["leverage"] != SourceNotApplicable {
		t.Fatalf("execution[] of the spot account: %+v", out)
	}
	// nothing declared: derived 1, still fully paid
	plain := fullyPaidSpec(t, "spot", "")
	cash, _ = resolveTSExecution(plain, plain.View(), "cash")
	if !cash.FullyPaid || cash.Leverage != 1 || cash.Sources["leverage"] != SourceDerived {
		t.Fatalf("no leverage declared: %+v", cash.Sources)
	}
}

// What the account itself writes above 1 on a fully paid account is a contradiction and a typed error; the shared
// top-level `execution` keys are not (they suit the contract account).
func TestExplicitLeverageOnSpotAccountIsAnError(t *testing.T) {
	for _, tc := range []struct{ name, key, value, field string }{
		{"account leverage", "", "", "accounts.cash.leverage"},
		{"margin_rate", "margin_rate", "0.5", "accounts.cash.margin_rate"},
		{"max_virtual_gross", "max_virtual_gross", "800", "accounts.cash.max_virtual_gross"},
		{"strategy_gross_limit", "strategy_gross_limit", "401", "accounts.cash.strategy_gross_limit"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec := fullyPaidSpec(t, "spot", "")
			if tc.key == "" {
				spec.View().Accounts["cash"].Leverage = 3
			} else {
				spec.View().AccountExecution = map[string]map[string]any{"cash": {tc.key: tc.value}}
			}
			_, issues := resolveTSExecution(spec, spec.View(), "cash")
			var found bool
			for _, issue := range issues {
				found = found || issue.Code == CodeExecutionLeverageUnsupported && issue.Field == tc.field && issue.Severity == config.SeverityError
			}
			if !found {
				t.Fatalf("want %s at %s: %+v", CodeExecutionLeverageUnsupported, tc.field, issues)
			}
		})
	}
	// own values within the fully paid limits are fine, and so are shared top-level values meant for the contract account
	spec := fullyPaidSpec(t, "spot", "")
	spec.View().AccountExecution = map[string]map[string]any{"cash": {"margin_rate": "1", "max_virtual_gross": "300"}}
	if _, issues := resolveTSExecution(spec, spec.View(), "cash"); len(issues) != 0 {
		t.Fatalf("own values within the fully paid limits: %+v", issues)
	}
	// shared top-level values meant for the contract account are no error on the spot account, but are clamped to the
	// fully paid values and shown as such (the contract account keeps them)
	shared := fullyPaidSpec(t, "spot", "execution: {margin_rate: '0.1', max_virtual_gross: '5000', strategy_gross_limit: '300', max_account_margin: '900'}\n")
	cash, issues := resolveTSExecution(shared, shared.View(), "cash")
	e := cash.Execution
	if len(issues) != 0 || e.MarginRate.String() != "1" || e.MaxVirtualGross.String() != "400" || e.StrategyGrossLimit.String() != "300" || e.MaxAccountMargin.String() != "400" ||
		cash.Sources["margin_rate"] != SourceClamped || cash.Sources["max_virtual_gross"] != SourceClamped || cash.Sources["max_account_margin"] != SourceClamped || cash.Sources["strategy_gross_limit"] != SourceConfig {
		t.Fatalf("shared execution keys on a spot account: %+v %v %+v", e, cash.Sources, issues)
	}
	out := liveExecution(shared, shared.View(), RunPlan{Topology: TopologyHub}, cash)
	if out.MarginRate != "1" || out.MaxVirtualGross != "400" || out.Sources["margin_rate"] != SourceClamped {
		t.Fatalf("execution[] of the clamped account: %+v", out)
	}
	fut, issues := resolveTSExecution(shared, shared.View(), "fut")
	if len(issues) != 0 || fut.Execution.MarginRate.String() != "0.1" || fut.Execution.MaxVirtualGross.String() != "5000" || fut.Sources["margin_rate"] != SourceConfig {
		t.Fatalf("the contract account keeps the shared values: %+v %v %+v", fut.Execution, fut.Sources, issues)
	}
}

// A margin session borrows and keeps the leverage; a session without a market type is never taken as fully paid
// (stock accounts may carry margin of their own).
func TestFullyPaidIsTheSpotSessionOnly(t *testing.T) {
	spec := fullyPaidSpec(t, "margin", "leverage: 2\n")
	d, issues := resolveTSExecution(spec, spec.View(), "cash")
	if len(issues) != 0 || d.FullyPaid || d.Leverage != 2 {
		t.Fatalf("margin session: %+v %+v", d, issues)
	}
	body := "env: dry_run\nbase_currency: USDT\nmarkets: {crypto: {venue: binance, profile: crypto}}\naccounts: {a: {}}\nwallet_amounts: {USDT: 1000}\nleverage: 3\npairs: ['BTC/USDT']\n"
	s, err := config.LoadSpec(liveLoad(&config.LoadOptions{NoDefault: true, DataDir: t.TempDir(), ConfigData: body}), false)
	if err != nil {
		t.Fatal(err)
	}
	if d, _ := resolveTSExecution(s, s.View(), "a"); d.FullyPaid || d.Leverage != 3 {
		t.Fatalf("no market type: fully paid %v leverage %d", d.FullyPaid, d.Leverage)
	}
}
