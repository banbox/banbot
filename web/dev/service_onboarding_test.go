package dev

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/web/workspace/setup"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestOnboardingStatusAuthAndWorkspaceIsolation(t *testing.T) {
	const secret = "db-password-must-stay-private"
	args := &config.CmdArgs{Configs: config.ArrString{"original.yml"}, ConfigData: secret, TimeZone: "UTC"}
	server, err := NewDevServer(DevDeps{
		Data: &data.RuntimeDeps{
			Env: &rtenv.Env{Config: config.NewSnapshotWithDirs(&config.Config{
				Database: &config.DatabaseConfig{Url: secret},
			}, t.TempDir(), "")},
		},
		SetupOnly: true, SetupArgs: args,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(server.Stop)
	args.Configs[0] = "mutated.yml"
	if server.setupArgs.Configs[0] != "original.yml" || server.setupArgs.ConfigData != secret || server.setupArgs.TimeZone != "UTC" {
		t.Fatal("setup arguments were not preserved independently of the caller")
	}
	q, conn, err := server.Conn()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	var latest int64
	for _, mode := range []string{"backtest", "backtest", "optimize"} {
		row, err := q.AddTask(context.Background(), ormu.AddTaskParams{Mode: mode, Config: secret, Status: ormu.BtStatusInit})
		if err != nil {
			t.Fatal(err)
		}
		if mode == "backtest" {
			latest = row.ID
		}
	}

	app := newWebApp()
	app.Use(webBasicAuth("test-password"))
	server.RegAPI(app.Group("/api/dev"))
	for _, authenticated := range []bool{false, true} {
		req := httptest.NewRequest(http.MethodGet, "/api/dev/onboarding/status", nil)
		if authenticated {
			req.SetBasicAuth("banbot", "test-password")
		}
		rsp, err := app.Test(req)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(rsp.Body)
		rsp.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		if !authenticated {
			if rsp.StatusCode != http.StatusUnauthorized {
				t.Fatalf("unauthenticated status = %d", rsp.StatusCode)
			}
			continue
		}
		if rsp.StatusCode != http.StatusOK || strings.Contains(string(body), secret) || strings.Contains(string(body), server.DataDir()) {
			t.Fatal("invalid status response or disclosure of private data")
		}
		var status setup.OnboardingStatus
		if err := json.Unmarshal(body, &status); err != nil {
			t.Fatal(err)
		}
		if !status.SetupOnly || status.Code != http.StatusOK || status.Database != setup.OnboardingError ||
			status.DataDir != setup.OnboardingReady || status.MarketData != setup.OnboardingBlocked ||
			status.Backtest != setup.OnboardingReady || status.LatestBacktestID != latest {
			t.Fatalf("unexpected status: %+v", status)
		}
		other := newDevServer(DevDeps{Data: &data.RuntimeDeps{
			Env: &rtenv.Env{Config: config.NewSnapshotWithDirs(&config.Config{}, t.TempDir(), "")},
		}, SetupOnly: true})
		t.Cleanup(other.Stop)
		empty := other.setupService().Onboarding(context.Background())
		if empty.WorkspaceID == status.WorkspaceID || empty.Backtest != setup.OnboardingMissing ||
			empty.LatestBacktestID != 0 || empty.Database != setup.OnboardingMissing {
			t.Fatalf("unexpected second workspace status: %+v", empty)
		}
		if _, err := os.Stat(other.PubDBPath()); !os.IsNotExist(err) {
			t.Fatal("status created a task database")
		}
	}
	req := httptest.NewRequest(http.MethodPost, "/api/dev/run_backtest", nil)
	req.SetBasicAuth("banbot", "test-password")
	rsp, testErr := app.Test(req)
	if testErr != nil {
		t.Fatal(testErr)
	}
	defer rsp.Body.Close()
	if rsp.StatusCode != http.StatusNotFound {
		t.Fatalf("setup-only backtest submission status = %d", rsp.StatusCode)
	}
}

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
		`CREATE TEMP TABLE exsymbol (id int, exchange text, exg_real text, market text, symbol text,
			combined boolean, list_ms bigint, delist_ms bigint, agg_rules text)`,
		`CREATE TEMP TABLE sranges (sid int, tbl text, timeframe text, start_ms bigint, stop_ms bigint, has_data boolean)`,
		`INSERT INTO exsymbol VALUES (1, 'binance', '', 'spot', 'BTC/USDT', false, 0, 0, ''),
			(2, 'binance', '', 'linear', 'BTC/USDT:USDT', false, 0, 0, ''),
			(3, 'bybit', '', 'spot', 'BTC/USDT', false, 0, 0, '')`,
		`INSERT INTO sranges VALUES (1, 'bar_crypto_1m', '1m', 60, 120, false), (1, 'funding_rate', '1h', 60, 120, true),
			(2, 'bar_crypto_1m', '1m', 60, 120, true), (3, 'bar_crypto_1m', '1m', 60, 120, true)`,
	} {
		if _, err := pool.Exec(ctx, query); err != nil {
			t.Fatalf("prepare temporary market fixtures: %v", err)
		}
	}
	s := newDevServer(DevDeps{Data: &data.RuntimeDeps{
		Env: &rtenv.Env{Storage: storage.NewStorage(pool, false, "")},
	}})
	t.Cleanup(s.Stop)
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
		database, coverage := s.setupService().InspectMarkets(ctx, markets)
		if database != setup.OnboardingReady || coverage != test.want {
			t.Errorf("%s %s: database %s, coverage %s, want ready/%s", test.exchange, test.market, database, coverage, test.want)
		}
	}
	pool.Close()
	if db, coverage := s.setupService().InspectMarkets(ctx, []core.MarketRef{{Label: "main", DataVenue: "binance", Type: "spot"}}); db != setup.OnboardingError || coverage != setup.OnboardingBlocked {
		t.Fatalf("closed database = %s/%s", db, coverage)
	}

	t.Setenv("ONBOARDING_TEST_DB_URL", dsn)
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "config.local.yml"), []byte("database: {url: '${ONBOARDING_TEST_DB_URL}'}\nmarkets: {main: {venue: binance, type: spot}}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	draftServer := newDevServer(DevDeps{
		Data: &data.RuntimeDeps{
			Env: &rtenv.Env{Config: config.NewSnapshotWithDirs(nil, dir, "")},
		}, SetupOnly: true,
		SetupArgs: &config.CmdArgs{ConfigData: "markets: {main: {type: linear}}"},
	})
	t.Cleanup(draftServer.Stop)
	status := draftServer.setupService().Onboarding(ctx)
	if status.Database != setup.OnboardingReady || status.MarketData != setup.OnboardingBlocked || len(status.Markets) != 1 ||
		status.Markets[0] != (core.MarketRef{Label: "main", DataVenue: "binance", TradeVenue: "binance", Type: "linear"}) {
		t.Fatalf("unexpected status from setup draft: %+v", status)
	}
}
