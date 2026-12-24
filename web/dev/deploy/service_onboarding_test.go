package deploy

import (
	"context"
	"os"
	"path/filepath"
	"strings"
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
	// The fixtures live in this session's temporary schema, which shadows whatever the database already holds. The
	// instrument master comes from the migration that creates it, so the fixture follows the current schema.
	queries := []string{`SET search_path TO pg_temp`}
	for _, section := range strings.Split(storage.DdlPgMigrations, "-- version") {
		_, body, _ := strings.Cut(section, "\n") // drop the version number that follows the marker
		for _, stmt := range strings.Split(body, ";") {
			if strings.Contains(stmt, "public.instrument_sid_seq AS") || strings.Contains(stmt, "CREATE TABLE IF NOT EXISTS public.instrument\n") {
				queries = append(queries, strings.ReplaceAll(stmt, "public.", ""))
			}
		}
	}
	if len(queries) != 3 {
		t.Fatal("the migrations no longer create the instrument table and its sid sequence")
	}
	queries = append(queries,
		`CREATE TEMP TABLE sranges (sid int, tbl text, timeframe text, start_ms bigint, stop_ms bigint, has_data boolean)`,
		`INSERT INTO instrument (sid, scope, symbol, kind) VALUES (1, 'binance', 'BTC/USDT', 'spot'),
			(2, 'binance', 'BTC/USDT:USDT', 'perp'), (3, 'bybit', 'BTC/USDT', 'spot')`,
		`INSERT INTO sranges VALUES (1, 'bar_crypto_1m', '1m', 60, 120, false), (1, 'funding_rate', '1h', 60, 120, true),
			(2, 'bar_crypto_1m', '1m', 60, 120, true), (3, 'bar_crypto_1m', '1m', 60, 120, true)`)
	for _, query := range queries {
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
