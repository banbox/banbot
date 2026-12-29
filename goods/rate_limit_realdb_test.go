package goods

import (
	"context"
	"testing"
	"time"

	"github.com/banbox/banbot/btime"
	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// limitedBarsVenue refuses the first bar request with a rate limit, then serves flat hourly bars.
type limitedBarsVenue struct {
	banexg.Venue
	refused int
}

func (v *limitedBarsVenue) Info() *banexg.ExgInfo {
	return &banexg.ExgInfo{ID: "univ", MarketType: banexg.MarketSpot}
}
func (v *limitedBarsVenue) HasApi(string, string) bool { return true }
func (v *limitedBarsVenue) GetMarket(symbol string) (*banexg.Market, *errs.Error) {
	return &banexg.Market{Symbol: symbol, Type: banexg.MarketSpot, Spot: true}, nil
}
func (v *limitedBarsVenue) FetchOHLCV(_, _ string, since int64, limit int, _ map[string]interface{}) ([]*banexg.Kline, *errs.Error) {
	if v.refused == 0 {
		v.refused++
		err := errs.NewMsg(errs.CodeRateLimit, "HTTP 429")
		err.Data = int64(7)
		return nil, err
	}
	var bars []*banexg.Kline
	for ms := since; len(bars) < limit; ms += 3600_000 {
		bars = append(bars, &banexg.Kline{Time: ms, Open: 1, High: 1, Low: 1, Close: 1, Volume: 1})
	}
	return bars, nil
}

// The bars of a pair filter wait out a venue rate limit and are handed out once.
func TestRealDBPairFilterBarsWaitOutARateLimit(t *testing.T) {
	storage := realDBStorage(t, "BANBOT_TEST_PG_URL", "timescale")
	var waits []time.Duration
	saved := exacct.StartupRetry
	defer func() { exacct.StartupRetry = saved }()
	exacct.StartupRetry.Sleep = func(_ context.Context, d time.Duration) error { waits = append(waits, d); return nil }

	sid := int32(1_900_000_000 + time.Now().UnixMicro()%100_000_000)
	catalog := ormCatalog.NewCatalogForVenue("univ")
	if err := catalog.CacheChecked(&orm.Instrument{ID: sid, Scope: "univ", Symbol: "A/USDT", Kind: orm.KindSpot, Base: "A", Quote: "USDT", ListMs: 1}); err != nil {
		t.Fatal(err)
	}
	deps := refDeps(catalog, nil)
	deps.Env.Clock = btime.NewClockState(true, nil)
	venue := &limitedBarsVenue{}
	deps.Exchange, deps.Storage = venue, storage
	handled := 0
	err := deps.loadBars([]string{"A/USDT"}, "1h", 3, time.Date(2025, 1, 2, 0, 0, 0, 0, time.UTC).UnixMilli(),
		func(_ string, bars []*banexg.Kline) { handled++ })
	if err != nil {
		t.Fatal(err)
	}
	if handled != 1 || len(waits) != 1 || waits[0] != 7*time.Second {
		t.Fatalf("handled=%d waits=%v", handled, waits)
	}
}
