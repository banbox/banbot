package preflight

// Contract samples of the position-mode fields of `tool check-account --json` (schema_version 3): the report of the
// real check-account code path (CheckAccounts: the live start's account check) for a one-way account, a hedge account
// and the three position_issue codes, produced against the offline venue doubles of this package. The golden files in
// testdata/check_account_position_mode/ are the samples; UPDATE_GOLDEN=1 regenerates them.

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// samplePositionVenue is a linear venue session whose account reports the given position mode and whose adapter
// declares the given position-mode capabilities. It answers every read of the check; the order methods exist only
// because a trading venue must have them, and a call to one records itself (the check is read-only).
type samplePositionVenue struct {
	banexg.Venue
	reported string
	caps     banexg.PositionModeCaps
	orders   *int
}

func (v samplePositionVenue) CreateOrder(string, string, string, float64, float64, map[string]interface{}) (*banexg.Order, *errs.Error) {
	*v.orders++
	return nil, nil
}
func (v samplePositionVenue) CancelOrder(string, string, map[string]interface{}) (*banexg.Order, *errs.Error) {
	*v.orders++
	return nil, nil
}
func (v samplePositionVenue) FetchOHLCV(string, string, int64, int, map[string]interface{}) ([]*banexg.Kline, *errs.Error) {
	return nil, nil
}

func (v samplePositionVenue) Info() *banexg.ExgInfo {
	return &banexg.ExgInfo{ID: "binance", MarketType: banexg.MarketLinear}
}
func (v samplePositionVenue) GetExg() *banexg.Exchange {
	return &banexg.Exchange{ExgInfo: v.Info(), PositionModes: v.caps}
}
func (v samplePositionVenue) SetNetDisable(bool) {}
func (v samplePositionVenue) Close() *errs.Error { return nil }
func (v samplePositionVenue) LoadMarkets(bool, map[string]interface{}) (banexg.MarketMap, *errs.Error) {
	return nil, nil
}
func (v samplePositionVenue) FetchBalance(map[string]interface{}) (*banexg.Balances, *errs.Error) {
	return &banexg.Balances{}, nil
}
func (v samplePositionVenue) FetchAccountAccess(map[string]interface{}) (*banexg.AccountAccess, *errs.Error) {
	return &banexg.AccountAccess{TradeKnown: true, TradeAllowed: true, PosMode: v.reported, MarginMode: banexg.MarginCross}, nil
}
func (v samplePositionVenue) FetchAccountPositions([]string, map[string]interface{}) ([]*banexg.Position, *errs.Error) {
	return nil, nil
}

// switchableSampleVenue is the same session on an adapter that can switch the account's position mode.
type switchableSampleVenue struct{ samplePositionVenue }

func (v switchableSampleVenue) SetPositionMode(string, map[string]interface{}) *errs.Error {
	return nil
}

const samplePositionConfig = `base_currency: USDT
env: prod
markets:
  crypto: {venue: binance, type: linear}
accounts:
  main: {venue: binance%s, prod: {api_key: sample-key, api_secret: sample-secret}}
run_policy:
  - {name: X, run_timeframes: [1h]}
`

func TestCheckAccountPositionModeSamples(t *testing.T) {
	hedgeCaps := banexg.PositionModeCaps{Hedge: true, SwitchNeedsFlat: true, SwitchNeedsNoOrders: true}
	cases := []struct {
		name       string
		policy     string // accounts.main.position_mode ("" = not written: oneway)
		reported   string
		caps       banexg.PositionModeCaps
		switchable bool
		// what the sample must show, checked apart from the golden file so a regenerated file cannot drift silently
		wantMode, wantPolicy, wantIssue string
		wantSwitchable                  bool
		wantSwitchTo                    string
	}{
		{"oneway_account", "", banexg.PosModeOneWay, hedgeCaps, true, banexg.PosModeOneWay, "oneway", "", false, ""},
		{"hedge_account", "hedge", banexg.PosModeHedge, hedgeCaps, true, banexg.PosModeHedge, "hedge", "", false, ""},
		{"position_mode_mismatch", "", banexg.PosModeHedge, hedgeCaps, true, banexg.PosModeHedge, "oneway", IssueModeMismatch, true, banexg.PosModeOneWay},
		{"position_mode_unsupported", "auto", banexg.PosModeHedge, banexg.PositionModeCaps{}, false, banexg.PosModeHedge, "auto", IssueModeUnsupported, false, banexg.PosModeOneWay},
		{"position_mode_unknown", "oneway", "", hedgeCaps, false, "", "oneway", IssueModeUnknown, false, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			policyKey := ""
			if c.policy != "" {
				policyKey = ", position_mode: " + c.policy
			}
			cfg, secrets := loadReportConfigText(t, strings.Replace(samplePositionConfig, "%s", policyKey, 1))
			orders := 0
			newVenue := func(string, map[string]interface{}) (banexg.Venue, *errs.Error) {
				base := samplePositionVenue{reported: c.reported, caps: c.caps, orders: &orders}
				if c.switchable {
					return switchableSampleVenue{base}, nil
				}
				return base, nil
			}
			report, err := CheckAccounts(context.Background(), cfg, secrets, AccountsOptions{NewVenue: newVenue,
				VenueTypes: func(string) []string { return []string{banexg.MarketLinear} }})
			if err != nil {
				t.Fatal(err)
			}
			if orders != 0 {
				t.Fatalf("the check placed or cancelled %d orders", orders)
			}
			raw, _ := json.MarshalIndent(report, "", "  ")
			raw = append(raw, '\n')
			path := filepath.Join("testdata", "check_account_position_mode", c.name+".golden.json")
			if os.Getenv("UPDATE_GOLDEN") == "1" {
				if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, raw, 0o644); err != nil {
					t.Fatal(err)
				}
			}
			want, rerr := os.ReadFile(path)
			if rerr != nil || !bytes.Equal(raw, want) {
				t.Fatalf("%s changed (UPDATE_GOLDEN=1 regenerates): %v\n%s", path, rerr, raw)
			}
			if strings.Contains(string(raw), "sample-secret") || strings.Contains(string(raw), "sample-key") {
				t.Fatalf("report leaked a credential: %s", raw)
			}
			// the sample says what it is a sample of
			if len(report.Results) != 1 || len(report.Results[0].MarketTypes) != 1 {
				t.Fatalf("results: %+v", report.Results)
			}
			got := report.Results[0].MarketTypes[0]
			issue := ""
			if got.PositionIssue != nil {
				issue = got.PositionIssue.Code
			}
			if got.PositionMode != c.wantMode || got.PositionPolicy != c.wantPolicy || issue != c.wantIssue || (c.wantIssue == "") != (got.Status == AccountPassed) {
				t.Fatalf("sample %s: mode %q policy %q issue %q status %q", c.name, got.PositionMode, got.PositionPolicy, issue, got.Status)
			}
			if got.PositionIssue != nil {
				i := got.PositionIssue
				if i.Switchable != c.wantSwitchable || i.SwitchTo != c.wantSwitchTo || i.Policy != c.wantPolicy || i.Message == "" {
					t.Fatalf("issue: %+v", i)
				}
			}
			// the file decodes strictly into the report type: a field the report lost or gained fails here
			dec := json.NewDecoder(bytes.NewReader(want))
			dec.DisallowUnknownFields()
			var decoded AccountsReport
			if err := dec.Decode(&decoded); err != nil {
				t.Fatalf("%s does not decode into AccountsReport: %v", path, err)
			}
		})
	}
}
