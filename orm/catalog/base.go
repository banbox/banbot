package catalog

import (
	"context"
	_ "embed"

	exgvenue "github.com/banbox/banbot/exg/venue"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// MarketLoad is the explicit input of LoadMarkets: the configuration and data directory the market snapshot
// settings are read from, and the runtime core that selects between live and configured-snapshot behaviour.
type MarketLoad struct {
	Config  *config.Config
	DataDir string
	// Core is the runtime state of the loading run (nil outside a runtime, e.g. maintenance commands).
	Core *core.State
	// Ctx reads the stored master of a run that resolves instruments from it (UsesStoredMaster); nil = what the
	// catalog already holds.
	Ctx context.Context
}

// MarketLoadOf is the MarketLoad of a runtime: the configuration snapshot it runs on and its core state.
func MarketLoadOf(snapshot *config.Spec, runtimeCore *core.State) MarketLoad {
	return MarketLoad{Config: snapshot.View(), DataDir: snapshot.DataDir(), Core: runtimeCore}
}

// LoadMarkets loads the markets of exchange: from the configured market snapshot when the venue has one, from the
// stored instrument master in an offline back-test or data run without one (UsesStoredMaster), else from the exchange. Contract venues that return no markets are reloaded for the symbols the catalog already
// knows. state may be nil when no catalog is involved.
func LoadMarkets(state *Catalog, exchange banexg.Venue, reload bool, load MarketLoad) (banexg.MarketMap, *errs.Error) {
	if exchange == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "exchange is required")
	}
	cfg := load.Config
	if hasConfiguredMarketSnapshotForConfig(cfg, exgvenue.VenueID(exchange), load.Core) {
		markets := make(banexg.MarketMap)
		if err := applyConfiguredMarketSnapshotForConfig(cfg, load.DataDir, load.Core, exchange, markets); err != nil {
			return nil, err
		}
		return markets, nil
	}
	exInfo := exchange.Info()
	if exInfo == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "exchange info is required")
	}
	if UsesStoredMaster(state, exchange, load) {
		return loadStoredMasterMarkets(state, exchange, load)
	}
	markets, err := banexg.MarketMap(nil), (*errs.Error)(nil)
	if probed := takeProbedMarkets(state, exchange); probed != nil && !reload {
		markets = probed
	} else {
		markets, err = exchange.LoadMarkets(reload, nil)
	}
	if err != nil || len(markets) > 0 || !exchange.IsContract(exInfo.MarketType) {
		return markets, err
	}
	items := state.ListSession(exInfo.ID, exInfo.MarketType)
	if len(items) == 0 {
		return markets, nil
	}
	loader := symbolScopedMarketLoader(exchange)
	if loader == nil {
		// A symbol-scoped reload is an adapter capability, not a generic
		// contract-market assumption. Keep the adapter's result unchanged when
		// it does not opt into that operation.
		return markets, nil
	}
	symbols := make([]string, 0, len(items))
	for _, it := range items {
		if it == nil || it.Symbol == "" {
			return nil, errs.NewMsg(errs.CodeRunTime, "symbol empty for cached market")
		}
		symbols = append(symbols, it.Symbol)
	}
	return loader.LoadMarketsForSymbols(true, symbols)
}

func symbolScopedMarketLoader(exchange banexg.Venue) banexg.SymbolScopedMarketLoader {
	if exchange == nil {
		return nil
	}
	loader, _ := exgvenue.Capability[banexg.SymbolScopedMarketLoader](exchange)
	return loader
}

func initializeLeverageBrackets(exchange banexg.Venue, account string, marketSnapshot bool) {
	if marketSnapshot {
		if err := exgvenue.InitLeverageBrackets(exchange); err != nil {
			log.Warn("InitLeverageBrackets fail", zap.String("err", err.Short()))
		}
		return
	}
	brackets, ok := exgvenue.Capability[banexg.LeverageBrackets](exchange)
	if !ok {
		// a venue without leverage tiers has nothing to load; its defaults (if any) are installed below
		if err := exgvenue.InitLeverageBrackets(exchange); err != nil {
			log.Warn("InitLeverageBrackets fail", zap.String("err", err.Short()))
		}
		return
	}
	err := brackets.LoadLeverageBrackets(false, map[string]interface{}{
		banexg.ParamAccount: account,
	})
	if err == nil {
		return
	}
	if err.Code == errs.CodeCredsRequired {
		log.Warn("no API credentials, use default leverage brackets for maint margin", zap.String("err", err.Short()))
	} else {
		log.Error("LoadLeverageBrackets fail, skip, maint margin calculation may have large deviation",
			zap.String("err", err.Short()))
	}
	if err = exgvenue.InitLeverageBrackets(exchange); err != nil {
		log.Warn("InitLeverageBrackets fail", zap.String("err", err.Short()))
	}
}
