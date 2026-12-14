package preflight

import (
	"bytes"
	"context"
	"encoding/json"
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
	access *banexg.AccountAccess
	reads  *[]string
}

func (v reportVenue) Info() *banexg.ExgInfo {
	return &banexg.ExgInfo{ID: "binance", MarketType: banexg.MarketLinear}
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
	*v.reads = append(*v.reads, "FetchBalance")
	if params[banexg.ParamAccount] == "bad" {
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
	cfg, secrets := loadReportConfigText(t, text)
	var reads []string
	var envs []any
	newVenue := func(name string, options map[string]interface{}) (banexg.Venue, *errs.Error) {
		envs = append(envs, options[banexg.OptEnv])
		return reportVenue{access: &banexg.AccountAccess{TradeKnown: true, TradeAllowed: true, PosMode: banexg.PosModeOneWay, MarginMode: banexg.MarginCross}, reads: &reads}, nil
	}
	report, err := CheckAccounts(context.Background(), cfg, secrets, AccountsOptions{Account: account, Env: env, NewVenue: newVenue})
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
