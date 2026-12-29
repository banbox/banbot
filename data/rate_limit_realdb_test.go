package data

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/internal/testutil"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/schemas"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// limitedWarmVenue refuses the first bar request with a rate limit, then serves flat hourly bars.
type limitedWarmVenue struct {
	banexg.Venue
	refused int
}

func (v *limitedWarmVenue) Info() *banexg.ExgInfo {
	return &banexg.ExgInfo{ID: "univ", MarketType: banexg.MarketSpot}
}
func (v *limitedWarmVenue) HasApi(string, string) bool { return true }
func (v *limitedWarmVenue) GetMarket(symbol string) (*banexg.Market, *errs.Error) {
	return &banexg.Market{Symbol: symbol, Type: banexg.MarketSpot, Spot: true}, nil
}
func (v *limitedWarmVenue) FetchOHLCV(_, _ string, since int64, limit int, _ map[string]interface{}) ([]*banexg.Kline, *errs.Error) {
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

// The warm-up download waits out a venue rate limit instead of failing the start.
func TestRealDBWarmUpWaitsOutARateLimit(t *testing.T) {
	testutil.RequireIntegration(t)
	url := os.Getenv("BANBOT_TEST_PG_URL")
	if url == "" {
		t.Skip("set BANBOT_TEST_PG_URL to run this test against a real timescaledb")
	}
	dbCfg := &config.DatabaseConfig{Url: url, DbType: "timescale", AutoCreate: true, MaxPoolSize: 10}
	storage, serr := ormStorage.OpenStorage(context.Background(), dbCfg, t.TempDir())
	if serr != nil {
		t.Fatal(serr)
	}
	t.Cleanup(storage.Close)
	if err := storage.EnsureSchema(context.Background(), dbCfg, schemas.RefSteps()); err != nil {
		t.Fatal(err)
	}
	var waits []time.Duration
	saved := exacct.StartupRetry
	defer func() { exacct.StartupRetry = saved }()
	exacct.StartupRetry.Sleep = func(_ context.Context, d time.Duration) error { waits = append(waits, d); return nil }

	ins := &orm.Instrument{ID: int32(1_800_000_000 + time.Now().UnixMicro()%100_000_000), Scope: "univ", Symbol: "B/USDT",
		Kind: orm.KindSpot, Base: "B", Quote: "USDT", ListMs: 1}
	symbols := ormCatalog.NewCatalogForVenue("univ")
	if err := symbols.CacheChecked(ins); err != nil {
		t.Fatal(err)
	}
	endMS := time.Date(2025, 1, 2, 0, 0, 0, 0, time.UTC).UnixMilli()
	deps := NewRuntimeDeps(&rtenv.Env{Core: core.NewStateWith(core.WithMode(core.ModeBacktest)), Clock: btime.NewClockState(true, nil),
		Symbols: symbols, Config: config.WrapSpec(&config.Config{}, ""), Storage: storage}, nil, nil, nil, nil)
	deps.Exchange = &limitedWarmVenue{}
	feeder := &Feeder{Instrument: ins, Symbols: symbols, Deps: deps, TfBars: map[string][]*orm.DataSeries{}}
	rows, err := feeder.getTfKlines("1h", endMS, 3, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 3 || len(waits) != 1 || waits[0] != 7*time.Second {
		t.Fatalf("rows=%d waits=%v", len(rows), waits)
	}
}
