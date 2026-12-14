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

func loadReportConfig(t *testing.T) (*config.Config, []string) {
	t.Helper()
	spec, err := config.LoadSpec(&config.LoadOptions{ConfigData: reportConfig, NoDefault: true, Env: config.EnvExpandAll(), TimeRangeOptional: true}, false)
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
	cfg, secrets := loadReportConfig(t)
	var reads []string
	newVenue := func(name string, options map[string]interface{}) (banexg.Venue, *errs.Error) {
		return reportVenue{access: &banexg.AccountAccess{TradeKnown: true, TradeAllowed: true, PosMode: banexg.PosModeOneWay, MarginMode: banexg.MarginCross}, reads: &reads}, nil
	}
	report, err := CheckAccounts(context.Background(), cfg, secrets, AccountsOptions{Account: account, NewVenue: newVenue})
	return report, reads, err
}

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
