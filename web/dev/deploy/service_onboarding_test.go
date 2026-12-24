package deploy

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/web/workspace/setup"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestOnboardingMarketPostgres(t *testing.T) {
	dsn := os.Getenv("BANBOT_ONBOARDING_TEST_PG")
	if dsn == "" {
		t.Skip("set BANBOT_ONBOARDING_TEST_PG to run the PostgreSQL coverage check")
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal("invalid PostgreSQL test connection configuration")
	}
	cfg.MaxConns = 1
	ctx := context.Background()
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal("could not create PostgreSQL test pool")
	}
	defer pool.Close()
	for _, query := range []string{
		// the instrument catalog's columns, as far as the scan reads them
		`CREATE TEMP TABLE instrument (sid int, ts int8 DEFAULT 0, symbol text, scope text, asset text DEFAULT 'crypto',
			kind text, inverse boolean DEFAULT false, product text DEFAULT '', base text DEFAULT '', quote text DEFAULT '',
			settle text DEFAULT '', multiplier float8 DEFAULT 0, tick float8 DEFAULT 0, tick_ladder text DEFAULT '',
			lot float8 DEFAULT 0, min_qty float8 DEFAULT 0, fractional boolean DEFAULT false, margin_rate float8 DEFAULT 0,
			max_leverage float8 DEFAULT 0, maker float8 DEFAULT 0, taker float8 DEFAULT 0, list_ms int8 DEFAULT 0,
			delist_ms int8 DEFAULT 0, expiry int8 DEFAULT 0, strike float8 DEFAULT 0, opt_type text DEFAULT '',
			underlying_sid int DEFAULT 0, calendar_id text DEFAULT '', tz text DEFAULT '', status text DEFAULT '',
			rule_overrides text DEFAULT '', combined boolean DEFAULT false, agg_rules text DEFAULT '',
			rules text DEFAULT '', fees text DEFAULT '', margin text DEFAULT '')`,
		`CREATE TEMP TABLE sranges (sid int, tbl text, timeframe text, start_ms bigint, stop_ms bigint, has_data boolean)`,
		`INSERT INTO instrument (sid, scope, kind, symbol) VALUES (1, 'binance', 'spot', 'BTC/USDT'),
			(2, 'binance', 'perp', 'BTC/USDT:USDT'), (3, 'bybit', 'spot', 'BTC/USDT')`,
		`INSERT INTO sranges VALUES (1, 'bar_crypto_1m', '1m', 60, 120, false), (1, 'funding_rate', '1h', 60, 120, true),
			(2, 'bar_crypto_1m', '1m', 60, 120, true), (3, 'bar_crypto_1m', '1m', 60, 120, true)`,
	} {
		if _, err := pool.Exec(ctx, query); err != nil {
			t.Fatalf("prepare temporary market fixtures: %v", err)
		}
	}
	s := newDevServer(testDeps{Data: &data.RuntimeDeps{
		Env: &rtenv.Env{Storage: storage.NewStorage(pool, false, "")},
	}})
	t.Cleanup(func() { s.Stop() })
	for _, test := range []struct {
		exchange, market string
		want             setup.OnboardingState
	}{
		{"binance", "spot", setup.OnboardingMissing},
		{"binance", "linear", setup.OnboardingReady},
		{"bybit", "spot", setup.OnboardingReady},
		// no venue market type = every instrument of the venue
		{"binance", "", setup.OnboardingReady},
		// no configured market
		{"", "", setup.OnboardingBlocked},
	} {
		var markets []core.MarketRef
		if test.exchange != "" {
			markets = []core.MarketRef{{Label: "main", DataVenue: test.exchange, TradeVenue: test.exchange, Type: test.market}}
		}
		database, coverage := s.SetupService().InspectMarkets(ctx, markets)
		if database != setup.OnboardingReady || coverage != test.want {
			t.Errorf("%s %s: database %s, coverage %s, want ready/%s", test.exchange, test.market, database, coverage, test.want)
		}
	}
	pool.Close()
	if db, coverage := s.SetupService().InspectMarkets(ctx, []core.MarketRef{{Label: "main", DataVenue: "binance", Type: "spot"}}); db != setup.OnboardingError || coverage != setup.OnboardingBlocked {
		t.Fatalf("closed database = %s/%s", db, coverage)
	}

	t.Setenv("ONBOARDING_TEST_DB_URL", dsn)
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "config.local.yml"), []byte("database: {url: '${ONBOARDING_TEST_DB_URL}'}\nmarkets: {main: {venue: binance, type: spot}}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	draftServer := newDevServer(testDeps{
		Data: &data.RuntimeDeps{
			Env: &rtenv.Env{Config: config.NewSpecWithDirs(nil, dir, "")},
		}, SetupOnly: true,
		SetupArgs: &config.LoadOptions{ConfigData: "markets: {main: {type: linear}}"},
	})
	t.Cleanup(func() { draftServer.Stop() })
	status := draftServer.SetupService().Onboarding(ctx)
	if status.Database != setup.OnboardingReady || status.MarketData != setup.OnboardingBlocked || len(status.Markets) != 1 ||
		status.Markets[0] != (core.MarketRef{Label: "main", DataVenue: "binance", TradeVenue: "binance", Type: "linear"}) {
		t.Fatalf("unexpected status from setup draft: %+v", status)
	}
}
