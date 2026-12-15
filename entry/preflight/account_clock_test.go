package preflight

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

type clockedReportVenue struct {
	reportVenue
	skew time.Duration
}

func (v clockedReportVenue) FetchServerTime(map[string]interface{}) (int64, *errs.Error) {
	return time.Now().Add(v.skew).UnixMilli(), nil
}

// The report carries the measured host/venue clock offset of a venue that offers a time endpoint, and a warning
// when it is beyond the tolerance; a venue without one reports none.
func TestCheckAccountsReportsTheVenueClockOffset(t *testing.T) {
	cfg, secrets := loadReportConfigText(t, reportConfig)
	for _, tc := range []struct {
		skew time.Duration
		warn bool
	}{{0, false}, {4 * time.Second, true}, {-4 * time.Second, true}} {
		var reads []string
		newVenue := func(name string, options map[string]interface{}) (banexg.Venue, *errs.Error) {
			access := &banexg.AccountAccess{TradeKnown: true, TradeAllowed: true}
			return clockedReportVenue{reportVenue{access: access, reads: &reads, marketType: banexg.MarketSpot}, tc.skew}, nil
		}
		report, err := CheckAccounts(context.Background(), cfg, secrets, AccountsOptions{Env: "prod", NewVenue: newVenue,
			VenueTypes: func(string) []string { return reportVenueTypes }})
		if err != nil {
			t.Fatal(err)
		}
		seen := 0
		for _, account := range report.Results {
			for _, one := range account.MarketTypes {
				if one.Status == AccountSkipped {
					continue
				}
				seen++
				if one.ClockOffsetMS == nil || *one.ClockOffsetMS < int64(tc.skew/time.Millisecond)-500 || *one.ClockOffsetMS > int64(tc.skew/time.Millisecond)+500 {
					t.Fatalf("skew %v: offset %v", tc.skew, one.ClockOffsetMS)
				}
				warned := strings.Contains(strings.Join(one.Warnings, "|"), "host clock differs from the venue clock")
				if warned != tc.warn {
					t.Fatalf("skew %v: warnings %v", tc.skew, one.Warnings)
				}
			}
		}
		if seen == 0 {
			t.Fatal("no account was checked")
		}
	}
}
