package entry

import (
	"context"
	"maps"
	"slices"
	"sort"
	"strings"

	"github.com/banbox/banbot/biz/control"
	"github.com/banbox/banbot/biz/dataio"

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
)

// CompareOrdersRequest are the inputs of `tool cmp-orders`. The exchange identity is taken from the first
// persisted backtest SID, never from the command's primary config by accident.
type CompareOrdersRequest struct {
	Backtest, BotName, Account string
	AmountRate                 float64
	SkipUnhit                  bool
}

// RunCompareOrders compares the exchange orders of an account with a backtest.
func RunCompareOrders(p Process, options CompareOrdersRequest) *errs.Error {
	if options.Account == "" || options.Backtest == "" || options.BotName == "" {
		return errs.NewMsg(errs.CodeParamRequired, "account, bt-path, and bot-name are required")
	}
	session, snapshot, err := openExplicitEntrySession(p)
	if err != nil {
		return err
	}
	defer session.close()
	sid, err := opt.ReadBacktestOrderSID(snapshot.ParsePath(options.Backtest))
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
		Backtest: snapshot.ParsePath(options.Backtest), BotName: options.BotName, Account: options.Account,
		AmountRate: options.AmountRate, SkipUnhit: options.SkipUnhit,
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

// DownOrdersRequest are the inputs of `live down-order`: Start and End bound the exchange download range
// independently of the runtime's YAML range; Pairs is a comma-separated symbol list (empty = the configured pairs).
type DownOrdersRequest struct {
	Account, Exchange, Market, Pairs, Start, End string
	Force                                        bool
}

// RunDownOrders downloads the exchange orders of an account.
func RunDownOrders(p Process, options DownOrdersRequest) *errs.Error {
	if options.Account == "" || options.Start == "" || options.End == "" {
		return errs.NewMsg(errs.CodeParamRequired, "account, timestart, and timeend are required")
	}
	// These flags provide the exchange download range independently of the runtime's YAML range.
	p.Load.ExplicitFlags = maps.Clone(p.Load.ExplicitFlags)
	delete(p.Load.ExplicitFlags, "timestart")
	session, snapshot, err := openExplicitEntrySession(p)
	if err != nil {
		return err
	}
	defer session.close()
	if options.Exchange == "" {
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
		options.Exchange = market.TradeVenue()
		if options.Market == "" {
			options.Market = market.Type
		}
	}
	if options.Pairs == "" && len(snapshot.View().Pairs) == 0 {
		return errs.NewMsg(errs.CodeParamRequired, "pairs is required")
	}
	rt, err := newRuntimeForOrderIdentity(session, snapshot, core.RunModeLive, options.Exchange, options.Market)
	if err != nil {
		return err
	}
	defer func() { rt.Shutdown() }()
	if options.Pairs == "" {
		// the configured pairs, as canonical symbols (Runtime.SyncMarkets resolved them)
		options.Pairs = strings.Join(rt.Config.View().Pairs, ",")
	}
	if options.Market == "" {
		// the venue's default market type
		market, marketErr := rt.Markets.Sole("exchange order download")
		if marketErr != nil {
			return marketErr
		}
		options.Market = marketTypeOf(market)
	}
	deps := rt.BizDeps()
	startMS, parseErr := btime.ParseTimeMSInLocation(options.Start, snapshot.Location())
	if parseErr != nil {
		return errs.New(errs.CodeParamInvalid, parseErr)
	}
	endMS, parseErr := btime.ParseTimeMSInLocation(options.End, snapshot.Location())
	if parseErr != nil {
		return errs.New(errs.CodeParamInvalid, parseErr)
	}
	set, err := dataio.NewExgOrderSet(deps, options.Account, options.Exchange, options.Market)
	if err != nil {
		return err
	}
	return set.Download(startMS, endMS, strings.Split(options.Pairs, ","), options.Force)
}

// CloseOrdersRequest are the inputs of `live close-order`: comma-separated accounts, pairs and strategies
// (empty = all); Exchange closes the exchange positions directly.
type CloseOrdersRequest struct {
	Accounts, Pairs, Strategies string
	Exchange                    bool
}

// RunCloseOrders closes orders by account, pair or strategy.
func RunCloseOrders(p Process, options CloseOrdersRequest) *errs.Error {
	session, snapshot, err := openExplicitEntrySession(p)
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
	if !options.Exchange {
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
		Accounts: []string{options.Accounts}, Pairs: []string{options.Pairs}, Strategies: []string{options.Strategies},
		Exchange: options.Exchange, Confirmed: true,
	})
	return err
}
