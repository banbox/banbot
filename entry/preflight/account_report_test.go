package preflight

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

const reportSecret = "SECRET_SENTINEL"

const reportConfig = `base_currency: USDT
env: prod
database: {url: 'postgresql://admin:` + reportSecret + `@127.0.0.1:1/test', db_type: postgres}
markets:
  crypto: {venue: binance, type: linear}
accounts:
  good: {venue: binance, prod: {api_key: ` + reportSecret + `, api_secret: ` + reportSecret + `}}
  bad: {venue: binance, prod: {api_key: ` + reportSecret + `, api_secret: ` + reportSecret + `}}
  paper: {venue: binance}
run_policy:
  - {name: X, run_timeframes: [1h]}
`

// reportVenue is a broker whose answers depend on the account. Every call is recorded: the check must only read.
type reportVenue struct {
	banexg.Venue
	access     *banexg.AccountAccess
	reads      *[]string
	marketType string
}

func (v reportVenue) Info() *banexg.ExgInfo {
	return &banexg.ExgInfo{ID: "binance", MarketType: v.marketType}
}
func (v reportVenue) SetNetDisable(bool) {}
func (v reportVenue) Close() *errs.Error { return nil }

func (v reportVenue) FetchOHLCV(string, string, int64, int, map[string]interface{}) ([]*banexg.Kline, *errs.Error) {
	return nil, nil
}

func (v reportVenue) CreateOrder(string, string, string, float64, float64, map[string]interface{}) (*banexg.Order, *errs.Error) {
	*v.reads = append(*v.reads, "CreateOrder")
	return nil, nil
}

func (v reportVenue) CancelOrder(string, string, map[string]interface{}) (*banexg.Order, *errs.Error) {
	*v.reads = append(*v.reads, "CancelOrder")
	return nil, nil
}

func (v reportVenue) LoadMarkets(bool, map[string]interface{}) (banexg.MarketMap, *errs.Error) {
	*v.reads = append(*v.reads, "LoadMarkets")
	return nil, nil
}

func (v reportVenue) FetchBalance(params map[string]interface{}) (*banexg.Balances, *errs.Error) {
	*v.reads = append(*v.reads, "FetchBalance:"+v.marketType)
	if params[banexg.ParamAccount] == "bad" || (v.marketType == banexg.MarketInverse && params[banexg.ParamAccount] == "good") {
		// a venue message that quotes the key: the report must scrub it
		return nil, errs.NewMsg(errs.CodeUnauthorized, "invalid key %s", reportSecret)
	}
	return &banexg.Balances{}, nil
}

func (v reportVenue) FetchAccountAccess(map[string]interface{}) (*banexg.AccountAccess, *errs.Error) {
	*v.reads = append(*v.reads, "FetchAccountAccess")
	return v.access, nil
}

func (v reportVenue) FetchAccountPositions([]string, map[string]interface{}) ([]*banexg.Position, *errs.Error) {
	*v.reads = append(*v.reads, "FetchAccountPositions")
	return nil, nil
}

func loadReportConfigText(t *testing.T, text string) (*config.Config, []string) {
	t.Helper()
	spec, err := config.LoadSpec(&config.LoadOptions{ConfigData: text, NoDefault: true, Env: config.EnvExpandAll(), TimeRangeOptional: true}, false)
	if err != nil {
		t.Fatal(err)
	}
	cfg := spec.View().Clone()
	if nerr := cfg.NormalizeRuntime(); nerr != nil {
		t.Fatal(nerr)
	}
	return cfg, spec.SecretValues()
}

func runReport(t *testing.T, account string) (*AccountsReport, []string, error) {
	return runReportEnv(t, reportConfig, account, "")
}

func runReportEnv(t *testing.T, text, account, env string) (*AccountsReport, []string, error) {
	return runReportTypes(t, text, account, env, nil)
}

// reportVenueTypes are the market types whose account the fake venue's adapter reads; spot is its default.
var reportVenueTypes = []string{banexg.MarketSpot, banexg.MarketLinear, banexg.MarketInverse}

func runReportTypes(t *testing.T, text, account, env string, types []string) (*AccountsReport, []string, error) {
	cfg, secrets := loadReportConfigText(t, text)
	var reads []string
	var envs []any
	newVenue := func(name string, options map[string]interface{}) (banexg.Venue, *errs.Error) {
		envs = append(envs, options[banexg.OptEnv])
		marketType, _ := options[banexg.OptMarketType].(string)
		if marketType == "" {
			marketType = banexg.MarketSpot
		}
		access := &banexg.AccountAccess{TradeKnown: true, TradeAllowed: true}
		if banexg.IsContract(marketType) {
			access.PosMode, access.MarginMode = banexg.PosModeOneWay, banexg.MarginCross
		}
		return reportVenue{access: access, reads: &reads, marketType: marketType}, nil
	}
	report, err := CheckAccounts(context.Background(), cfg, secrets, AccountsOptions{Account: account, Env: env, MarketTypes: types, NewVenue: newVenue,
		VenueTypes: func(string) []string { return reportVenueTypes }})
	lastEnvs = envs
	return report, reads, err
}

// lastEnvs are the venue environments of the last runReportEnv.
var lastEnvs []any

func TestCheckAccountsGolden(t *testing.T) {
	report, reads, err := runReport(t, "")
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.MarshalIndent(report, "", "  ")
	raw = append(raw, '\n')
	const path = "testdata/check_accounts.golden.json"
	if os.Getenv("UPDATE_GOLDEN") == "1" {
		if err := os.MkdirAll("testdata", 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, raw, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, rerr := os.ReadFile(path)
	if rerr != nil || !bytes.Equal(raw, want) {
		t.Fatalf("check-account JSON changed (UPDATE_GOLDEN=1 regenerates): %v\n%s", rerr, raw)
	}
	if strings.Contains(string(raw), reportSecret) || strings.Contains(string(raw), "postgresql://") {
		t.Fatalf("report leaked a secret: %s", raw)
	}
	if report.OK || report.Failed != 1 || report.Skipped != 1 || report.Checked != 2 {
		t.Fatalf("counts: %+v", report)
	}
	// read-only: only market table, balance and access reads
	for _, call := range reads {
		if strings.HasPrefix(call, "Create") || strings.HasPrefix(call, "Cancel") {
			t.Fatalf("unexpected venue call %s", call)
		}
	}
}

func TestCheckAccountsSelectsOneAccount(t *testing.T) {
	report, _, err := runReport(t, "good")
	if err != nil || len(report.Results) != 1 || report.Results[0].Status != AccountPassed || !report.OK {
		t.Fatalf("%+v %v", report, err)
	}
	if _, _, err := runReport(t, "nope"); err != ErrUnknownAccount {
		t.Fatalf("unknown account: %v", err)
	}
}

// typeStatuses renders the market types of an account as "type=status[/reason][labels]".
func typeStatuses(result AccountResult) string {
	parts := make([]string, 0, len(result.MarketTypes))
	for _, one := range result.MarketTypes {
		text := one.MarketType + "=" + one.Status
		if one.Reason != "" {
			text += "/" + one.Reason
		}
		parts = append(parts, text+"["+strings.Join(one.Markets, ",")+"]")
	}
	return strings.Join(parts, " ")
}

const multiTypeConfig = `base_currency: USDT
env: prod
markets:
  fut: {venue: binance, type: linear, profile: crypto}
  spot: {venue: binance, type: spot, profile: crypto}
  spot2: {venue: binance, profile: crypto}
accounts:
  good: {venue: binance, prod: {api_key: K, api_secret: S}}
run_policy:
  - {name: X, run_timeframes: [1h]}
`

// The default is what the configuration declares for the account, not the adapter's default market type: an account
// bound to a contract market and a spot market is checked on both, each on its own session. A market without a
// type is the venue's default and folds into the market that names it.
func TestCheckAccountsDefaultsToDeclaredMarketTypes(t *testing.T) {
	report, reads, err := runReportTypes(t, multiTypeConfig, "", "", nil)
	if err != nil || report.Selection != SelectDeclared || !report.OK || report.Checked != 1 {
		t.Fatalf("%+v %v", report, err)
	}
	if got := typeStatuses(report.Results[0]); got != "linear=passed[fut] spot=passed[spot,spot2]" {
		t.Fatalf("market types: %s", got)
	}
	linear := report.Results[0].MarketTypes[0]
	if linear.PositionMode != banexg.PosModeOneWay || linear.MarginMode != banexg.MarginCross || report.Results[0].MarketTypes[1].PositionMode != "" {
		t.Fatalf("facts are per market type: %+v", report.Results[0].MarketTypes)
	}
	if strings.Count(strings.Join(reads, " "), "FetchBalance:linear") != 1 || strings.Count(strings.Join(reads, " "), "FetchBalance:spot") != 1 {
		t.Fatalf("one balance read per market type: %v", reads)
	}
	// only the contract account has positions to read the margin mode from
	if strings.Count(strings.Join(reads, " "), "FetchAccountPositions") != 0 {
		t.Fatalf("margin mode was reported by the venue, positions need no read: %v", reads)
	}
}

// --type selects market types the configuration does not declare; each is probed on a session of that type and
// reported separately, one failing type fails the account, and a type the venue's adapter reads no account for
// is skipped with a reason instead of being answered by another type's account.
func TestCheckAccountsSelectedMarketTypes(t *testing.T) {
	report, _, err := runReportTypes(t, reportConfig, "good", "", []string{banexg.MarketSpot})
	if err != nil || report.Selection != SelectExplicit || !report.OK || typeStatuses(report.Results[0]) != "spot=passed[]" {
		t.Fatalf("one type: %+v %v", report, err)
	}
	report, reads, err := runReportTypes(t, reportConfig, "good", "", []string{SelectAll})
	if err != nil || report.Selection != SelectAll || report.OK || report.Failed != 1 || report.Results[0].Status != AccountFailed ||
		typeStatuses(report.Results[0]) != "spot=passed[] linear=passed[crypto] inverse=failed[]" {
		t.Fatalf("all: %+v %v", report, err)
	}
	for _, call := range reads {
		if strings.HasPrefix(call, "Create") || strings.HasPrefix(call, "Cancel") {
			t.Fatalf("unexpected venue call %s", call)
		}
	}
	report, _, err = runReportTypes(t, reportConfig, "good", "", []string{banexg.MarketOption, banexg.MarketLinear})
	if err != nil || !report.OK || report.Results[0].Status != AccountPassed ||
		typeStatuses(report.Results[0]) != "option=skipped/market_type_not_offered[] linear=passed[crypto]" {
		t.Fatalf("not offered: %+v %v", report, err)
	}
	report, _, err = runReportTypes(t, reportConfig, "good", "", []string{banexg.MarketOption})
	if err != nil || !report.OK || report.Skipped != 1 || report.Results[0].Status != AccountSkipped {
		t.Fatalf("only a type that is not offered: %+v %v", report, err)
	}
	for _, bad := range [][]string{{"futures"}, {SelectAll, banexg.MarketSpot}} {
		if _, _, err := runReportTypes(t, reportConfig, "good", "", bad); !errors.Is(err, ErrUnknownMarketType) {
			t.Fatalf("%v: %v", bad, err)
		}
	}
}

// The balance floor of wallet_amounts applies to the market types the configuration trades, not to a type that
// was only selected for the check.
func TestCheckAccountsBalanceFloorOnlyOnDeclaredTypes(t *testing.T) {
	text := strings.Replace(reportConfig, "env: prod", "env: prod\nwallet_amounts: {USDT: 1000}", 1)
	report, _, err := runReportTypes(t, text, "good", "", []string{banexg.MarketSpot, banexg.MarketLinear})
	if err != nil || typeStatuses(report.Results[0]) != "spot=passed[] linear=failed[crypto]" {
		t.Fatalf("%+v %v", report, err)
	}
	// an account the configuration trades on several market types: the one amount is held against the largest of
	// their wallets, and a floor no wallet reaches fails every declared type (the fake venue holds nothing)
	text = strings.Replace(multiTypeConfig, "base_currency: USDT", "base_currency: USDT\nwallet_amounts: {USDT: 1000}", 1)
	report, _, err = runReportTypes(t, text, "", "", nil)
	if err != nil || len(report.Results) == 0 || report.OK {
		t.Fatalf("%+v %v", report, err)
	}
	for _, one := range report.Results[0].MarketTypes {
		if one.Status != AccountFailed || len(one.Errors) != 1 || !strings.Contains(one.Errors[0], "on every market type") || len(one.Warnings) != 0 {
			t.Fatalf("%s: %+v", one.MarketType, one)
		}
	}
}

const testEnvConfig = `base_currency: USDT
env: test
markets:
  crypto: {venue: binance, type: linear}
accounts:
  good:
    venue: binance
    prod: {api_key: PROD_KEY, api_secret: PROD_SECRET}
    test: {api_key: TEST_KEY, api_secret: TEST_SECRET}
  paper: {venue: binance}
run_policy:
  - {name: X, run_timeframes: [1h]}
`

// The environment follows the configuration (test: the testnet and the test credentials), --env overrides it, and
// a dry_run environment holds no credentials, so nothing is checked.
func TestCheckAccountsFollowsEnv(t *testing.T) {
	report, _, err := runReportEnv(t, testEnvConfig, "", "")
	if err != nil || report.Env != "test" || report.Results[0].Account != "good" || report.Results[0].Status != AccountPassed ||
		report.Results[1].Status != AccountSkipped || report.Results[1].Reason != SkipNoCredentials {
		t.Fatalf("env test: %+v %v", report, err)
	}
	for _, env := range lastEnvs {
		if env != "test" {
			t.Fatalf("venue opened for env %v, want test", env)
		}
	}
	report, _, err = runReportEnv(t, testEnvConfig, "", "prod")
	if err != nil || report.Env != "prod" || report.Results[0].Status != AccountPassed {
		t.Fatalf("override prod: %+v %v", report, err)
	}
	for _, env := range lastEnvs {
		if env == "test" { // prod venues carry no env option
			t.Fatalf("venue opened for env %v, want prod", env)
		}
	}
	dry := strings.Replace(testEnvConfig, "env: test", "env: dry_run", 1)
	report, reads, err := runReportEnv(t, dry, "", "")
	if err != nil || !report.OK || report.Env != "dry_run" || report.Checked != 0 || report.Skipped != 2 || report.Results[0].Reason != SkipDryRunEnv || len(reads) != 0 {
		t.Fatalf("dry_run: %+v reads %v %v", report, reads, err)
	}
}

// balanceVenue answers FetchBalance with the totals of its broker.
type balanceVenue struct {
	reportVenue
	id     string
	totals map[string]float64
}

func (v *balanceVenue) Info() *banexg.ExgInfo {
	return &banexg.ExgInfo{ID: v.id, MarketType: v.marketType}
}

func (v *balanceVenue) FetchBalance(map[string]interface{}) (*banexg.Balances, *errs.Error) {
	return &banexg.Balances{Total: v.totals}, nil
}

const twoCurrencyConfig = `base_currency: USD
env: prod
markets:
  crypto: {venue: binance, type: spot, profile: crypto, quote: USDT}
  us_stock: {data: eodhd, broker: longbridge, asset: [stock, etf]}
venues: {eodhd: {api_key: tok}}
wallet_amounts: {USDT: 5000, USD: 20000}
pairs: [BTC/USDT, AAPL.US]
accounts:
  crypto_acc: {venue: binance, prod: {api_key: KEYCRYPTO, api_secret: SECCRYPTO}}
  stock_acc: {venue: longbridge, prod: {api_key: KEYSTOCK, api_secret: SECSTOCK, token: TOKSTOCK}}
run_policy:
  - {name: X, run_timeframes: [1h]}
`

// An account is held to the capital it declares in its OWN settlement currency, not to every currency of
// wallet_amounts: the crypto account holds no USD and must not fail for it.
func TestCheckAccountsBalanceFloorIsPerAccountCurrency(t *testing.T) {
	check := func(venueBalances map[string]map[string]float64) map[string]string {
		cfg, secrets := loadReportConfigText(t, twoCurrencyConfig)
		var reads []string
		newVenue := func(name string, options map[string]interface{}) (banexg.Venue, *errs.Error) {
			marketType, _ := options[banexg.OptMarketType].(string)
			if marketType == "" {
				marketType = banexg.MarketSpot
			}
			access := &banexg.AccountAccess{TradeKnown: true, TradeAllowed: true}
			return &balanceVenue{reportVenue: reportVenue{access: access, reads: &reads, marketType: marketType}, id: name, totals: venueBalances[name]}, nil
		}
		report, err := CheckAccounts(context.Background(), cfg, secrets, AccountsOptions{NewVenue: newVenue, VenueTypes: func(string) []string { return reportVenueTypes }})
		if err != nil {
			t.Fatal(err)
		}
		out := map[string]string{}
		for _, result := range report.Results {
			var errsOf []string
			for _, one := range result.MarketTypes {
				errsOf = append(errsOf, one.Errors...)
			}
			out[result.Account] = string(result.Status) + " " + strings.Join(errsOf, ";")
		}
		return out
	}
	got := check(map[string]map[string]float64{"binance": {"USDT": 5200}, "longbridge": {"USD": 25000}})
	if got["crypto_acc"] != "passed " || got["stock_acc"] != "passed " {
		t.Fatalf("each account holds its own currency: %v", got)
	}
	got = check(map[string]map[string]float64{"binance": {"USDT": 1000}, "longbridge": {"USD": 25000}})
	// (USD 25000 holds the 20000 the stock account declares)
	if !strings.HasPrefix(got["crypto_acc"], "failed Balance below 1/3 of wallet_amounts: USDT 1000") || strings.Contains(got["crypto_acc"], "USD ") || got["stock_acc"] != "passed " {
		t.Fatalf("only the account short of its own capital fails: %v", got)
	}
}

// A declared capital above the balance is a typed issue: an error of `tool check-account` while the balance is above
// the 1/3 floor (the start that creates the ledger is refused, a later start is not), the floor error below it, and
// no issue when the balance covers the capital. The issue is per account, in its own settlement currency.
func TestCheckAccountsReportsCapitalExceedsBalance(t *testing.T) {
	ledger := map[string]bool{}
	run := func(venueBalances map[string]map[string]float64) map[string]AccountResult {
		cfg, secrets := loadReportConfigText(t, twoCurrencyConfig)
		var reads []string
		newVenue := func(name string, options map[string]interface{}) (banexg.Venue, *errs.Error) {
			marketType, _ := options[banexg.OptMarketType].(string)
			if marketType == "" {
				marketType = banexg.MarketSpot
			}
			access := &banexg.AccountAccess{TradeKnown: true, TradeAllowed: true}
			return &balanceVenue{reportVenue: reportVenue{access: access, reads: &reads, marketType: marketType}, id: name, totals: venueBalances[name]}, nil
		}
		report, err := CheckAccounts(context.Background(), cfg, secrets, AccountsOptions{NewVenue: newVenue, VenueTypes: func(string) []string { return reportVenueTypes }, LedgerExists: func(account string) bool { return ledger[account] }, LedgerSource: LedgerSourceFlag})
		if err != nil {
			t.Fatal(err)
		}
		out := map[string]AccountResult{}
		for _, result := range report.Results {
			out[result.Account] = result
		}
		return out
	}
	issueOf := func(r AccountResult) *CapitalIssue {
		if len(r.MarketTypes) == 0 {
			return nil
		}
		return r.MarketTypes[0].CapitalIssue
	}
	covered := run(map[string]map[string]float64{"binance": {"USDT": 5000}, "longbridge": {"USD": 20000}})
	for name, result := range covered {
		if result.Status != AccountPassed || issueOf(result) != nil {
			t.Fatalf("%s: a balance that covers the capital passes without an issue: %+v", name, result)
		}
	}
	// 3000 of 5000 USDT: above the floor (1666.67), below the capital; the stock account is unaffected
	between := run(map[string]map[string]float64{"binance": {"USDT": 3000}, "longbridge": {"USD": 20000}})
	crypto := between["crypto_acc"]
	issue := issueOf(crypto)
	if crypto.Status != AccountFailed || issue == nil || issue.Code != CodeCapitalExceedsBalance || issue.Currency != "USDT" ||
		issue.Capital != 5000 || issue.Balance != 3000 || issue.BelowFloor || issue.LedgerSource != LedgerSourceFlag || between["stock_acc"].Status != AccountPassed || issueOf(between["stock_acc"]) != nil {
		t.Fatalf("between the floor and the capital: %+v issue %+v stock %+v", crypto, issue, between["stock_acc"])
	}
	if errs := crypto.MarketTypes[0].Errors; len(errs) != 1 || !strings.HasPrefix(errs[0], "[capital_exceeds_balance] ") {
		t.Fatalf("the issue is also an error text: %v", errs)
	}
	// the same balance with the account's ledger in place: the engine would start, so the type passes with a warning
	ledger["crypto_acc"] = true
	kept := run(map[string]map[string]float64{"binance": {"USDT": 3000}, "longbridge": {"USD": 20000}})
	one := kept["crypto_acc"].MarketTypes[0]
	if kept["crypto_acc"].Status != AccountPassed || len(one.Errors) != 0 || len(one.Warnings) != 1 || !strings.HasPrefix(one.Warnings[0], "[capital_exceeds_balance] ") ||
		one.CapitalIssue == nil || !one.CapitalIssue.LedgerExists || one.CapitalIssue.BelowFloor {
		t.Fatalf("a ledger exists: the issue is a warning and the account passes: %+v", one)
	}
	// ... and below the floor even a ledger does not start
	keptLow := run(map[string]map[string]float64{"binance": {"USDT": 1000}, "longbridge": {"USD": 20000}})
	if keptLow["crypto_acc"].Status != AccountFailed || !issueOf(keptLow["crypto_acc"]).LedgerExists || !issueOf(keptLow["crypto_acc"]).BelowFloor {
		t.Fatalf("below the floor with a ledger: %+v", keptLow["crypto_acc"])
	}
	ledger["crypto_acc"] = false
	// below the floor: the floor error is the only text, the issue says so
	below := run(map[string]map[string]float64{"binance": {"USDT": 1000}, "longbridge": {"USD": 20000}})
	issue = issueOf(below["crypto_acc"])
	if issue == nil || !issue.BelowFloor || len(below["crypto_acc"].MarketTypes[0].Errors) != 1 ||
		!strings.HasPrefix(below["crypto_acc"].MarketTypes[0].Errors[0], "Balance below 1/3 of wallet_amounts") {
		t.Fatalf("below the floor: %+v", below["crypto_acc"])
	}
}

// A live start only warns: the creation of the ledger decides, with the typed account.ErrCapitalExceedsBalance.
func TestCapitalIssueIsAWarningAtStart(t *testing.T) {
	results := []MarketTypeResult{{MarketType: "spot", Markets: []string{"m"}, Status: AccountPassed, Errors: []string{}, Warnings: []string{},
		balances: &banexg.Balances{Total: map[string]float64{"USDT": 3000}}}}
	capitalIssues("", results, map[string]float64{"USDT": 5000}, false, false)
	one := results[0]
	if one.Status != AccountPassed || len(one.Errors) != 0 || len(one.Warnings) != 1 || one.CapitalIssue == nil || one.CapitalIssue.BelowFloor {
		t.Fatalf("a start warns and keeps the account: %+v", one)
	}
}
