package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	datasource "github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/entry"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/web/dev"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap/zapcore"
)

const stdioFixtureEnv = "BANBOT_MCP_SMOKE_FIXTURE"
const stdioFixtureStrategy = "smoke"

// The handler validates this configuration without connecting to the database.
// The scheduler starts this same executable as the cancellable backtest child.
const stdioBacktestConfig = `markets: {crypto: {venue: binance, type: spot}}
time_start: '2024-01-01'
time_end: '2024-01-02'
wallet_amounts: {USDT: 1000}
base_currency: USDT
stake_amount: 10
run_timeframes: [1m]
run_policy: [{name: smoke}]
database: {url: 'postgres://127.0.0.1:1/smoke'}
bt_no_kline_download: true
`

func runStdioFixture(args []string) error {
	output := os.Stdout
	os.Stdout = os.Stderr
	logger, props, err := log.InitLoggerWithWriteSyncer(&log.Config{Level: "info"},
		zapcore.Lock(zapcore.AddSync(os.Stderr)), nil)
	if err != nil {
		return err
	}
	log.ReplaceGlobals(logger, props)

	flags := flag.NewFlagSet("mcp", flag.ContinueOnError)
	dataDir := flags.String("datadir", "", "")
	project := flags.String("project-dir", "", "")
	configPath := flags.String("config", "", "")
	readOnly := flags.Bool("read-only", false, "")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *dataDir == "" || *project == "" || *configPath == "" {
		return errors.New("stdio fixture requires datadir, project-dir and config")
	}

	registerFixtureStrategy()
	cfg := &config.Config{Markets: config.SingleMarket("crypto", "binance", "spot"), BaseCurrency: "USDT"}
	if cfgErr := cfg.NormalizeMarkets(); cfgErr != nil {
		return cfgErr
	}
	snapshot := config.NewSpecWithDirs(cfg, *dataDir, *project, time.UTC)
	markets, exErr := exgmarket.NewMarkets(cfg, exgmarket.MarketOptions{NetDisable: true})
	if exErr != nil {
		return exErr
	}
	defer markets.Close()
	symbols := catalog.NewCatalog()
	symbols.BindMarkets(markets)
	ctx := context.Background()
	state, stateErr := core.NewState(ctx)
	if stateErr != nil {
		return stateErr
	}
	defer state.Close()
	state.SetLogger(logger)
	server, serverErr := dev.NewDevServer(dev.DevDeps{
		Data: &data.RuntimeDeps{
			Env: &rtenv.Env{Config: snapshot, Core: state, Clock: btime.NewClockState(false, time.UTC), Storage: storage.NewStorage(nil, false, ""), Symbols: symbols, Markets: markets},

			Catalog: datasource.NewDataSourceCatalog(),
		},
		BacktestPreflight: entry.ValidateBacktestRunSpec,
	})
	if serverErr != nil {
		return serverErr
	}
	defer func() {
		server.Stop()
		server.Join()
	}()
	if *readOnly {
		registry := server.MCPRegistry().WithAllowedTools(func(name string) bool {
			switch name {
			case "get_kb", "get_task", "list_strategies":
				return true
			default:
				return false
			}
		})
		return registry.RunStdio(ctx, os.Stdin, output, mcp.Read)
	}
	if err := server.RunMCPStdio(ctx, os.Stdin, output, false); err != nil {
		return fmt.Errorf("fixture MCP stdio: %w", err)
	}
	return nil
}

// registerFixtureStrategy registers the strategy the fixture config runs, as a strategy project would from init.
func registerFixtureStrategy() {
	strat.RegisterStrategy(stdioFixtureStrategy, func(*config.RunPolicyConfig) *strat.TradeStrat {
		return &strat.TradeStrat{}
	})
}

func listFixtureStrategies(args []string) error {
	if !slices.Equal(args, []string{"list_strats"}) {
		return errors.New("expected tool list_strats")
	}
	registerFixtureStrategy()
	names := slices.Sorted(maps.Keys(strat.SnapshotStrategyFactories()))
	fmt.Println(strings.Join(names, "\n"))
	return nil
}
