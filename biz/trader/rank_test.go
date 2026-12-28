package trader

import (
	"context"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/orm/schemas"

	"github.com/banbox/banbot/pkg/sched"
	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/goods"
	"github.com/banbox/banbot/internal/testutil"
	"github.com/banbox/banbot/orm/catalog"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg/errs"
)

// TestPairRankings calculates rankings for source pairs across multiple cron-triggered refreshes
func TestPairRankings(t *testing.T) {
	testutil.RequireLive(t, testutil.ExchangeHosts...)
	testBackTest = true
	args := &config.LoadOptions{NoDefault: false}
	if dir, text, ok := testutil.HermeticDBConfig(); ok {
		args = &config.LoadOptions{NoDefault: true, DataDir: dir, ConfigData: text}
	}

	snapshot, err := config.LoadRuntimeSpec(args)
	if err != nil {
		t.Fatalf("load config failed: %v", err)
	}
	cfg := snapshot.View()
	markets, err := exgmarket.NewMarkets(cfg, exgmarket.MarketOptions{Env: cfg.Env})
	if err != nil {
		t.Fatalf("setup markets failed: %v", err)
	}
	defer markets.Close()
	storage, err := ormStorage.OpenStorage(context.Background(), cfg.Database, snapshot.DataDir())
	if err != nil {
		t.Fatalf("open storage failed: %v", err)
	}
	defer storage.Close()
	if err = storage.EnsureSchema(context.Background(), cfg.Database, schemas.RefSteps()); err != nil {
		t.Fatalf("setup storage failed: %v", err)
	}
	state, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	state.SetMode(core.ModeBacktest)
	clock := btime.NewClockState(true, nil)
	symbols := catalog.NewCatalogWithStorage(storage, nil, "")
	symbols.BindMarkets(markets)
	if _, err = symbols.SyncMarkets(context.Background(), markets, catalog.MarketSyncOptions{Config: cfg, DataDir: snapshot.DataDir(), Core: state}); err != nil {
		if err.Code == errs.CodeNetFail || strings.Contains(err.Message(), "exchange request failed") {
			t.Skipf("live exchange is not reachable from this host: %v", err)
		}
		t.Fatalf("load markets failed: %v", err)
	}

	sourcePairs := cfg.Pairs
	if len(sourcePairs) == 0 {
		t.Skip("config.Pairs is empty")
	}
	// The pair list is refreshed from the pair manager only: drop the static pairs from the runtime config.
	runCfg := snapshot.View()
	runCfg.Pairs = nil
	deps := &goods.FilterContext{
		Env: &rtenv.Env{Core: state, Clock: clock, Symbols: symbols, Markets: markets, Config: config.WrapSpec(runCfg, snapshot.DataDir())},

		ShowLog: false,
	}

	if cfg.PairMgr == nil || cfg.PairMgr.Cron == "" {
		t.Skip("config.PairMgr.Cron not configured")
	}

	schedule, err_ := sched.NewCronScheduler(cfg.PairMgr.Cron)
	if err_ != nil {
		t.Fatalf("parse cron failed: %v", err_)
	}

	t.Logf("Source pairs: %v\n", sourcePairs)

	// Generate test times from TimeRange
	startTime := time.UnixMilli(cfg.TimeRange.StartMS)
	endTime := time.UnixMilli(cfg.TimeRange.EndMS)

	currentTime := startTime
	for currentTime.Before(endTime) {
		cronTime := schedule.Next(currentTime)
		if cronTime.After(endTime) {
			break
		}
		cronTimeMS := cronTime.UnixMilli()

		clock.SetTimeMS(cronTimeMS)
		dynamicPairs, err := goods.RefreshPairList(deps, cronTimeMS)
		if err != nil {
			t.Errorf("refresh pair list failed (%s): %v", cronTime.Format("2006-01-02"), err)
			currentTime = cronTime.Add(time.Hour)
			continue
		}

		dynamicNames := make([]string, 0, len(dynamicPairs))
		for _, ins := range dynamicPairs {
			dynamicNames = append(dynamicNames, ins.Symbol)
		}
		rankings := calculateRankings(sourcePairs, dynamicNames)

		t.Logf("\n=== %s ===", cronTime.Format("2006-01-02 15:04:05"))
		t.Logf("Total count: %d, Rankings: %v", len(dynamicPairs), rankings)

		currentTime = cronTime.Add(time.Hour)
	}
}

func calculateRankings(sourcePairs, dynamicPairs []string) []int {
	positionMap := make(map[string]int)
	for i, pair := range dynamicPairs {
		positionMap[pair] = i + 1
	}

	rankings := make([]int, len(sourcePairs))
	for i, pair := range sourcePairs {
		if rank, exists := positionMap[pair]; exists {
			rankings[i] = rank
		}
	}
	sort.Ints(rankings)
	return rankings
}
