package entry

import (
	"context"
	"maps"
	"slices"
	"sort"
	"strings"

	"github.com/banbox/banbot/control"
	"github.com/banbox/banbot/tools/dataio"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormo"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/runtime"
	"github.com/banbox/banexg/errs"
	"github.com/spf13/cobra"
)

type runtimeCompareOrdersOptions struct {
	backtest, botName, account string
	amountRate                 float64
	skipUnhit                  bool
}

// NewRuntimeCompareExgBTOrdersCommand creates the explicit-runtime order
// comparison CLI. Its exchange identity is taken from the first persisted
// backtest SID, never from the command's primary config by accident.
func NewRuntimeCompareExgBTOrdersCommand() *cobra.Command {
	options := &runtimeCompareOrdersOptions{}
	command := newRuntimeConfigCommand("cmp-orders", "compare exchange orders with a backtest", func(args *config.CmdArgs) *errs.Error {
		return runRuntimeCompareExgBTOrders(args, options)
	}, false)
	command.Aliases = []string{"cmp_orders"}
	command.Flags().StringVar(&options.botName, "bot-name", "", "bot name used for live trading")
	command.Flags().StringVar(&options.account, "account", "", "account whose API key will fetch orders")
	command.Flags().StringVar(&options.backtest, "bt-path", "", "backtest order file")
	command.Flags().Float64Var(&options.amountRate, "amt-rate", 0.1, "amount difference threshold from 0 to 1")
	command.Flags().BoolVar(&options.skipUnhit, "skip-unhit", true, "skip backtest pairs with no exchange orders")
	return command
}

func runRuntimeCompareExgBTOrders(args *config.CmdArgs, options *runtimeCompareOrdersOptions) *errs.Error {
	if options == nil || options.account == "" || options.backtest == "" || options.botName == "" {
		return errs.NewMsg(errs.CodeParamRequired, "account, bt-path, and bot-name are required")
	}
	session, snapshot, err := openExplicitEntrySession(args)
	if err != nil {
		return err
	}
	defer session.close()
	sid, err := opt.ReadBacktestOrderSID(snapshot.ParsePath(options.backtest))
	if err != nil {
		return err
	}
	identity, venue, err := lookupStoredSymbolByID(session.ctx, session.storage, sid)
	if err != nil {
		return err
	}
	rt, err := newRuntimeForOrderIdentity(session, snapshot, core.RunModeLive, venue, exgmarket.MarketTypeOf(identity.Kind, identity.Inverse))
	if err != nil {
		return err
	}
	defer func() { rt.Shutdown() }()
	if compareErr := opt.CompareExgBTOrders(opt.CompareOrdersOptions{
		Backtest: snapshot.ParsePath(options.backtest), BotName: options.botName, Account: options.account,
		AmountRate: options.amountRate, SkipUnhit: options.skipUnhit,
	}, opt.CompareOrdersDeps{Runtime: rt.BizDeps(), Identity: identity, Logger: rt.Core.Log()}); compareErr != nil {
		return errs.New(errs.CodeRunTime, compareErr)
	}
	return nil
}

// newRuntimeForOrderIdentity composes the runtime of ONE market on the venue (and venue market type) an order
// command names or a stored instrument belongs to: the configured market of that identity, else a market derived
// from the configuration (identityConfig).
func newRuntimeForOrderIdentity(session *explicitEntrySession, snapshot *config.Spec, mode, name, market string) (*runtime.Runtime, *errs.Error) {
	if session == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "order runtime identity is required")
	}
	child, err := snapshotForOrderIdentity(snapshot, name, market)
	if err != nil {
		return nil, err
	}
	return session.newRuntime(child, mode, btime.UTCStamp())
}

func snapshotForOrderIdentity(snapshot *config.Spec, name, market string) (*config.Spec, *errs.Error) {
	if snapshot == nil || snapshot.View() == nil || name == "" {
		return nil, errs.NewMsg(core.ErrBadConfig, "order runtime identity is required")
	}
	cfg, err := identityConfig(snapshot.View(), name, market)
	if err != nil {
		return nil, err
	}
	return config.NewSpecWithDirs(cfg, snapshot.DataDir(), snapshot.StrategyDir(), snapshot.Location()), nil
}

// lookupStoredSymbolByID reads a stored instrument and the venue it is reached through: the venue that aliases
// it, else its scope (ormCatalog.Catalog.VenueOf).
func lookupStoredSymbolByID(ctx context.Context, storage *ormStorage.Storage, sid int32) (*orm.Instrument, string, *errs.Error) {
	if storage == nil || sid <= 0 {
		return nil, "", errs.NewMsg(core.ErrBadConfig, "stored symbol SID is required")
	}
	q, conn, err := storage.Conn(ctx)
	if err != nil {
		return nil, "", err
	}
	defer conn.Release()
	items, listErr := ormCatalog.On(q).ListInstrumentsByIDs(ctx, []int32{sid})
	if listErr != nil {
		return nil, "", errs.New(core.ErrDbReadFail, listErr)
	}
	if len(items) == 0 || items[0] == nil {
		return nil, "", errs.NewMsg(errs.CodeParamInvalid, "stored backtest symbol SID %d was not found", sid)
	}
	aliases, listErr := ormCatalog.On(q).ListAliases(ctx, "")
	if listErr != nil {
		return nil, "", errs.New(core.ErrDbReadFail, listErr)
	}
	catalog := ormCatalog.NewCatalog()
	if cacheErr := catalog.CacheChecked(items[0]); cacheErr != nil {
		return nil, "", errs.New(core.ErrBadConfig, cacheErr)
	}
	catalog.SetAliases(slices.DeleteFunc(aliases, func(a *orm.SymbolAlias) bool { return a == nil || a.Sid != sid }))
	return items[0], catalog.VenueOf(items[0]), nil
}

type runtimeDownOrdersOptions struct {
	account, exchange, market, pairs, start, end string
	force                                        bool
}

func NewRuntimeDownExgOrdersCommand() *cobra.Command {
	options := &runtimeDownOrdersOptions{}
	command := newRuntimeConfigCommand("down-order", "download exchange orders for an account", func(args *config.CmdArgs) *errs.Error {
		return runRuntimeDownExgOrders(args, options)
	}, false)
	command.Aliases = []string{"down_order"}
	command.Flags().StringVar(&options.account, "account", "", "account whose API key will fetch orders")
	command.Flags().StringVar(&options.exchange, "exchange", "", "venue identifier; default: the broker of the configuration's only market")
	command.Flags().StringVar(&options.market, "market", "", "venue market type: spot, linear, inverse, or option; default: the market's `type`")
	command.Flags().StringVar(&options.start, "timestart", "", "start time in a supported time format")
	command.Flags().StringVar(&options.end, "timeend", "", "end time in a supported time format")
	command.Flags().StringVar(&options.pairs, "pairs", "", "comma-separated symbols")
	command.Flags().BoolVar(&options.force, "force", false, "force checking from the order timestamp")
	return command
}

func runRuntimeDownExgOrders(args *config.CmdArgs, options *runtimeDownOrdersOptions) *errs.Error {
	if options == nil || options.account == "" || options.start == "" || options.end == "" {
		return errs.NewMsg(errs.CodeParamRequired, "account, timestart, and timeend are required")
	}
	configArgs := *args
	// These flags provide the exchange download range independently of the runtime's YAML range.
	configArgs.ExplicitFlags = maps.Clone(args.ExplicitFlags)
	delete(configArgs.ExplicitFlags, "timestart")
	session, snapshot, err := openExplicitEntrySession(&configArgs)
	if err != nil {
		return err
	}
	defer session.close()
	if options.exchange == "" {
		// default: the broker of the configuration's only market
		cfg := snapshot.View()
		labels := cfg.MarketLabels()
		if len(labels) != 1 {
			return errs.NewMsg(errs.CodeParamRequired, "--exchange is required: the configuration has markets %s", strings.Join(labels, ", "))
		}
		market := cfg.Markets[labels[0]]
		if market.TradeVenue() == "" {
			return errs.NewMsg(errs.CodeNotSupport, "market %s has no broker: there are no exchange orders to download", labels[0])
		}
		options.exchange = market.TradeVenue()
		if options.market == "" {
			options.market = market.Type
		}
	}
	if options.pairs == "" && len(snapshot.View().Pairs) == 0 {
		return errs.NewMsg(errs.CodeParamRequired, "pairs is required")
	}
	rt, err := newRuntimeForOrderIdentity(session, snapshot, core.RunModeLive, options.exchange, options.market)
	if err != nil {
		return err
	}
	defer func() { rt.Shutdown() }()
	if options.pairs == "" {
		// the configured pairs, as canonical symbols (Runtime.SyncMarkets resolved them)
		options.pairs = strings.Join(rt.Config.View().Pairs, ",")
	}
	if options.market == "" {
		// the venue's default market type
		market, marketErr := rt.Markets.Sole("exchange order download")
		if marketErr != nil {
			return marketErr
		}
		options.market = marketTypeOf(market)
	}
	deps := rt.BizDeps()
	startMS, parseErr := btime.ParseTimeMSInLocation(options.start, snapshot.Location())
	if parseErr != nil {
		return errs.New(errs.CodeParamInvalid, parseErr)
	}
	endMS, parseErr := btime.ParseTimeMSInLocation(options.end, snapshot.Location())
	if parseErr != nil {
		return errs.New(errs.CodeParamInvalid, parseErr)
	}
	set, err := dataio.NewExgOrderSet(deps, options.account, options.exchange, options.market)
	if err != nil {
		return err
	}
	return set.Download(startMS, endMS, strings.Split(options.pairs, ","), options.force)
}

type runtimeTradeCloseOptions struct {
	accounts   string
	pairs      string
	strategies string
	exchange   bool
}

// NewRuntimeTradeCloseCommand creates the explicit-runtime close-order CLI.
func NewRuntimeTradeCloseCommand() *cobra.Command {
	options := &runtimeTradeCloseOptions{}
	command := newRuntimeConfigCommand("close-order", "close orders by account, pair, or strategy", func(args *config.CmdArgs) *errs.Error {
		return runRuntimeTradeClose(args, options)
	}, false)
	command.Aliases = []string{"close_order"}
	command.Flags().StringVar(&options.accounts, "account", "", "comma-separated accounts; empty means all")
	command.Flags().StringVar(&options.pairs, "pair", "", "comma-separated pairs; empty means all")
	command.Flags().StringVar(&options.strategies, "strat", "", "comma-separated strategies; empty means all")
	command.Flags().BoolVar(&options.exchange, "exg", false, "close exchange positions directly")
	return command
}

func runRuntimeTradeClose(args *config.CmdArgs, options *runtimeTradeCloseOptions) *errs.Error {
	if options == nil {
		return errs.NewMsg(core.ErrBadConfig, "close-order options are required")
	}
	session, snapshot, err := openExplicitEntrySession(args)
	if err != nil {
		return err
	}
	defer session.close()
	rt, err := session.newRuntime(snapshot, core.RunModeLive, btime.UTCStamp())
	if err != nil {
		return err
	}
	defer func() { rt.Shutdown() }()
	deps := rt.BizDeps()
	if !options.exchange {
		accounts := make([]string, 0, len(deps.AccountConfigs()))
		for account, accountCfg := range deps.AccountConfigs() {
			if accountCfg != nil && !accountCfg.NoTrade {
				accounts = append(accounts, account)
			}
		}
		sort.Strings(accounts)
		if initErr := ormo.InitLiveTasksWithState(deps.Context(), deps.Orders, accounts, snapshot.View().Name, deps.Core.IsReal()); initErr != nil {
			return initErr
		}
	}
	_, err = control.CloseOrders(deps, control.TradeCloseRequest{
		Accounts: []string{options.accounts}, Pairs: []string{options.pairs}, Strategies: []string{options.strategies},
		Exchange: options.exchange, Confirmed: true,
	})
	return err
}
