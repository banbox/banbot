package entry

import (
	"context"
	"errors"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/venue"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

type fakeFunding struct {
	history  []*banexg.FundingRate
	histErr  *errs.Error
	mark     float64
	histCall int
}

func (f *fakeFunding) FetchFundingRate(string, map[string]interface{}) (*banexg.FundingRateCur, *errs.Error) {
	return &banexg.FundingRateCur{MarkPrice: f.mark}, nil
}
func (f *fakeFunding) FetchFundingRates([]string, map[string]interface{}) ([]*banexg.FundingRateCur, *errs.Error) {
	return nil, nil
}
func (f *fakeFunding) FetchFundingRateHistory(_ string, since int64, _ int, _ map[string]interface{}) ([]*banexg.FundingRate, *errs.Error) {
	f.histCall++
	if f.histErr != nil {
		return nil, f.histErr
	}
	var out []*banexg.FundingRate
	for _, r := range f.history {
		if r.Timestamp >= since {
			out = append(out, r)
		}
	}
	return out, nil
}

func perpUnit() venue.BanexgInstrument {
	return venue.BanexgInstrument{Symbol: "BTC/USDT:USDT", Instrument: ledger.Instrument{ID: "btc", Version: "v1", Valuation: ledger.ValuationLinearPerpetual, SettlementCurrency: "USDT",
		QuantityStep: dnum.RequireFromString("0.001"), PriceTick: dnum.RequireFromString("0.1"), ContractSize: dnum.RequireFromString("1"), MoneyScale: 8}}
}

type feedFixture struct {
	feed    *paperFundingFeed
	fetch   *fakeFunding
	now     int64
	applied map[string]ledger.BookEvent
	order   []string
	failApp error
}

func newFeedFixture(t *testing.T) *feedFixture {
	x := &feedFixture{fetch: &fakeFunding{mark: 51000}, now: 1_000_000, applied: map[string]ledger.BookEvent{}}
	x.feed = newPaperFundingFeed("acct", "fake", []venue.BanexgInstrument{perpUnit()}, x.fetch, func() int64 { return x.now })
	x.feed.apply = func(_ context.Context, ev ledger.BookEvent) error {
		if x.failApp != nil {
			return x.failApp
		}
		if _, dup := x.applied[ev.ID]; !dup { // the account absorbs a repeated id
			x.applied[ev.ID] = ev
			x.order = append(x.order, ev.ID)
		}
		return nil
	}
	return x
}

func TestPaperFundingFeedSettlesOnce(t *testing.T) {
	x := newFeedFixture(t)
	ctx := context.Background()
	x.fetch.history = []*banexg.FundingRate{{Timestamp: 500_000, FundingRate: 0.5}} // before the start: not caught up
	x.feed.poll(ctx)
	if len(x.applied) != 0 {
		t.Fatalf("a settlement before the feed started was applied: %v", x.order)
	}
	x.now = 2_000_000
	x.fetch.history = append(x.fetch.history, &banexg.FundingRate{Timestamp: 1_500_000, FundingRate: 0.0001}, &banexg.FundingRate{Timestamp: 1_600_000, FundingRate: 0})
	x.feed.poll(ctx)
	x.feed.poll(ctx) // the same history again
	id := ledger.FundingEventID("btc", 1_500_000)
	ev, ok := x.applied[id]
	if !ok || len(x.applied) != 1 || ev.Kind != ledger.EventFunding || !ev.Price.Equal(dnum.NewFromFloat(51000)) || !ev.Rate.Equal(dnum.NewFromFloat(0.0001)) || ev.AtMS != 1_500_000 {
		t.Fatalf("applied = %+v", x.applied)
	}
	// a restarted feed starts at its own start time; the id keeps a re-delivery a no-op
	y := newFeedFixture(t)
	y.now, y.applied, y.fetch.history = 1_400_000, x.applied, x.fetch.history
	y.feed = newPaperFundingFeed("acct", "fake", []venue.BanexgInstrument{perpUnit()}, y.fetch, func() int64 { return 1_400_000 })
	y.feed.apply = x.feed.apply
	y.feed.poll(ctx)
	if len(x.applied) != 1 {
		t.Fatalf("a re-delivery booked twice: %v", x.order)
	}
}

func TestPaperFundingFeedMarkFallbackAndRetry(t *testing.T) {
	x := newFeedFixture(t)
	ctx := context.Background()
	x.now = 2_000_000
	x.fetch.history = []*banexg.FundingRate{{Timestamp: 1_500_000, FundingRate: 0.0002}}

	// no venue mark and no quote: nothing is booked and the settlement stays due
	x.fetch.mark = 0
	x.feed.poll(ctx)
	if len(x.applied) != 0 {
		t.Fatal("booked without a mark")
	}
	// the paper venue's visible mid is the fallback mark
	x.feed.quote = func(context.Context, string, int64) (dnum.Dec, bool) { return dnum.NewFromFloat(50000), true }
	x.feed.poll(ctx)
	if ev := x.applied[ledger.FundingEventID("btc", 1_500_000)]; !ev.Price.Equal(dnum.NewFromFloat(50000)) {
		t.Fatalf("fallback mark: %+v", x.applied)
	}

	// a fetch error keeps the cursor: the next poll books the settlement
	x.fetch.histErr = errs.NewMsg(errs.CodeNetFail, "down")
	x.fetch.history = append(x.fetch.history, &banexg.FundingRate{Timestamp: 1_700_000, FundingRate: 0.0003})
	x.feed.poll(ctx)
	x.feed.poll(ctx) // the warning is rate limited, the poll still retries
	if len(x.applied) != 1 {
		t.Fatal("booked during a fetch error")
	}
	x.fetch.histErr = nil
	x.feed.poll(ctx)
	if len(x.applied) != 2 {
		t.Fatalf("not retried: %v", x.order)
	}

	// a booking error also keeps the cursor
	x.fetch.history = append(x.fetch.history, &banexg.FundingRate{Timestamp: 1_800_000, FundingRate: 0.0003})
	x.failApp = errors.New("owner busy")
	x.feed.poll(ctx)
	x.failApp = nil
	x.feed.poll(ctx)
	if len(x.applied) != 3 {
		t.Fatalf("a failed booking was not retried: %v", x.order)
	}
}

func TestResolvePaperFundingModes(t *testing.T) {
	perp := []venue.BanexgInstrument{perpUnit()}
	spot := venue.BanexgInstrument{Symbol: "BTC/USDT", Instrument: ledger.Instrument{ID: "s", Valuation: ledger.ValuationSpot}}
	feed := &fakeFunding{}
	cases := []struct {
		name    string
		policy  string
		units   []venue.BanexgInstrument
		fetcher banexg.FundingFetcher
		want    paperFundingMode
	}{
		{"no perpetual", config.FundingVenueRate, []venue.BanexgInstrument{spot}, feed, paperFundingNone},
		{"explicit zero applies nothing", config.FundingExplicitZero, perp, feed, paperFundingZero},
		{"venue rate with feed", config.FundingVenueRate, perp, feed, paperFundingFeedOn},
		{"unset is venue rate", "", perp, feed, paperFundingFeedOn},
		{"no feed falls back with a warning", config.FundingVenueRate, perp, nil, paperFundingFallback},
	}
	for _, c := range cases {
		if got := resolvePaperFunding("acct", "fake", c.policy, c.units, c.fetcher); got != c.want {
			t.Errorf("%s: mode %d, want %d", c.name, got, c.want)
		}
	}
}

func TestHubPaperFundingPolicyValidation(t *testing.T) {
	cash := dnum.RequireFromString("1000")
	ok := func(env, policy string) error {
		return checkHubAccountCredentials(HubAccountConfig{PaperCash: cash, PaperFunding: policy}, env)
	}
	for _, p := range []string{"", config.FundingVenueRate, config.FundingExplicitZero} {
		if err := ok(core.RunEnvDryRun, p); err != nil {
			t.Errorf("dry_run %q: %v", p, err)
		}
	}
	for _, p := range []string{"required-stream", "storage", "bogus"} {
		if ok(core.RunEnvDryRun, p) == nil {
			t.Errorf("dry_run accepted %q", p)
		}
	}
	if !paperFundingPolicy(config.FundingVenueRate, false) || !paperFundingPolicy(config.FundingExplicitZero, false) || paperFundingPolicy("", false) || !paperFundingPolicy("", true) || paperFundingPolicy("required-stream", true) {
		t.Fatal("paperFundingPolicy")
	}
	cfg := &config.Config{Env: core.RunEnvDryRun}
	if err := cfg.ValidateLiveRunPlan(config.LiveRunFacts{Hub: true, FundingPolicies: []string{config.FundingVenueRate}}, nil); err == nil {
		t.Error("factor dry_run Hub accepted venue-rate")
	}
	if err := cfg.ValidateLiveRunPlan(config.LiveRunFacts{Hub: true, FundingPolicies: []string{config.FundingExplicitZero}}, nil); err != nil {
		t.Errorf("factor dry_run explicit-zero: %v", err)
	}
}
