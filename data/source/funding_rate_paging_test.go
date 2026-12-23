package source

import (
	"context"
	"testing"

	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// pagedFundingVenue answers one venue page of at most size rows from since (or, when newestOnly, the newest page
// whatever since says), with the row before since repeated as an inclusive-boundary venue does.
type pagedFundingVenue struct {
	banexg.Venue
	stamps     []int64
	size       int
	newestOnly bool
	calls      int
}

func (v *pagedFundingVenue) FetchFundingRate(string, map[string]interface{}) (*banexg.FundingRateCur, *errs.Error) {
	return nil, nil
}

func (v *pagedFundingVenue) FetchFundingRates([]string, map[string]interface{}) ([]*banexg.FundingRateCur, *errs.Error) {
	return nil, nil
}

func (v *pagedFundingVenue) FetchFundingRateHistory(_ string, since int64, _ int, params map[string]interface{}) ([]*banexg.FundingRate, *errs.Error) {
	v.calls++
	until := params[banexg.ParamUntil].(int64)
	first := 0
	for first < len(v.stamps) && v.stamps[first] < since {
		first++
	}
	if v.newestOnly {
		first = max(len(v.stamps)-v.size, 0)
	}
	var out []*banexg.FundingRate
	for i := max(first-1, 0); i < len(v.stamps) && i < first+v.size && v.stamps[i] <= until; i++ {
		out = append(out, &banexg.FundingRate{Timestamp: v.stamps[i], FundingRate: 0.0001})
	}
	return out, nil
}

func TestFetchFundingRatesPagesWithoutGapsOrDuplicates(t *testing.T) {
	const step = int64(8 * 3600 * 1000)
	start := currentUTCMonthStartMS()
	var stamps []int64
	for i := range 250 {
		stamps = append(stamps, start+int64(i+1)*step)
	}
	venue := &pagedFundingVenue{stamps: stamps, size: 100}
	rates, err := fetchExchangeFundingRates(context.Background(), venue, "BTC/USDT:USDT", start, stamps[len(stamps)-1])
	if err != nil {
		t.Fatal(err)
	}
	if len(rates) != len(stamps) || venue.calls != 3 {
		t.Fatalf("rows=%d calls=%d, want %d rows in 3 calls", len(rates), venue.calls, len(stamps))
	}
	for i, item := range rates {
		if item.Timestamp != stamps[i] {
			t.Fatalf("row %d is %d, want %d", i, item.Timestamp, stamps[i])
		}
	}

	// A venue that ignores since must not loop, and the request past its newest row ends the paging.
	stale := &pagedFundingVenue{stamps: stamps, size: 100, newestOnly: true}
	if _, err = fetchExchangeFundingRates(context.Background(), stale, "BTC/USDT:USDT", start, stamps[len(stamps)-1]+step); err != nil {
		t.Fatal(err)
	}
	if stale.calls != 2 {
		t.Fatalf("calls=%d, want 2", stale.calls)
	}
}
