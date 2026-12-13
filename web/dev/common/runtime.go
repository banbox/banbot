package common

import (
	"context"
	"path/filepath"
	"slices"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/orm/sqlitex"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/web/workspace/setup"
	"github.com/banbox/banbot/web/workspace/symbols"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

func (s *Core) PubDBPath() string {
	if s == nil || s.Data == nil || s.Data.Config == nil {
		return ""
	}
	return filepath.Join(s.Data.Config.DataDir(), ormu.DBName+".db")
}

func (s *Core) DataDir() string {
	if s == nil || s.Data == nil || s.Data.Config == nil {
		return ""
	}
	return s.Data.Config.DataDir()
}

func (s *Core) StrategyDir() string {
	if s == nil || s.Data == nil || s.Data.Config == nil {
		return ""
	}
	return s.Data.Config.StrategyDir()
}

func (s *Core) BacktestDir() string { return filepath.Join(s.DataDir(), "backtest") }

func (s *Core) Logger() *zap.Logger {
	if s == nil || s.Data == nil || s.Data.Core == nil {
		return log.L()
	}
	return s.Data.Core.Log()
}

func (s *Core) Symbols() *catalog.Catalog {
	if s != nil && s.Data != nil {
		return s.Data.Symbols
	}
	return nil
}

func DataConnFor(ctx context.Context, deps *data.RuntimeDeps) (*ormStorage.Queries, *pgxpool.Conn, *errs.Error) {
	return symbols.Connect(ctx, deps)
}

// markets are the markets of the dev runtime (label order), nil for a setup-only server.
func (s *Core) Markets() *exgmarket.Markets {
	if s == nil || s.Data == nil {
		return nil
	}
	if s.Data.Markets.Len() > 0 {
		return s.Data.Markets
	}
	if s.Data.Symbols != nil {
		return s.Data.Symbols.Markets()
	}
	return nil
}

// marketRefs lists the runtime's markets for payloads: label, profile, data venue, trading venue, venue type.
func (s *Core) MarketRefs() []core.MarketRef {
	refs := []core.MarketRef{}
	if markets := s.Markets(); markets.Len() > 0 {
		refs = markets.Refs()
	}
	return refs
}

// configDataSource is the flat data-source evidence of a configuration shown beside a report or a draft: the
// market labels and their data venues (comma separated, label order) and the data namespace.
func ConfigDataSource(cfg *config.Config, namespace any) map[string]any {
	var labels, venues []string
	for _, ref := range setup.MarketRefs(cfg) {
		labels = append(labels, ref.Label)
		if !slices.Contains(venues, ref.DataVenue) {
			venues = append(venues, ref.DataVenue)
		}
	}
	return map[string]any{"markets": strings.Join(labels, ","), "venues": strings.Join(venues, ","), "namespace": namespace}
}

// marketSymbols lists the instruments of the named markets of the runtime by canonical symbol (no label = every
// market). Labels the runtime does not have are skipped.
func (s *Core) MarketSymbols(labels ...string) map[string]*orm.Instrument {
	res := make(map[string]*orm.Instrument)
	symbols := s.Symbols()
	if symbols == nil {
		return res
	}
	for _, market := range s.Markets().List() {
		if len(labels) > 0 && !slices.Contains(labels, market.Label) {
			continue
		}
		for symbol, ins := range symbols.MarketSymbols(market) {
			if _, ok := res[symbol]; !ok {
				res[symbol] = ins
			}
		}
	}
	return res
}

// market selects one market of the runtime by label. Without a label the runtime must have exactly one market:
// with several the typed several-markets error tells the client to name one.
func (s *Core) Market(label, operation string) (*exgmarket.MarketCtx, *errs.Error) {
	return s.Markets().Pick(operation, label, "the market parameter")
}

// dataFor returns the data dependencies scoped to one market of the runtime (its data venue), selected as in
// market. The cleanup function is kept for callers that hold the view for the duration of a task.
func (s *Core) DataFor(_ context.Context, label, operation string) (*data.RuntimeDeps, *exgmarket.MarketCtx, func(), *errs.Error) {
	if s == nil || s.Data == nil {
		return nil, nil, nil, errs.NewMsg(errs.CodeParamRequired, "dev server data dependencies are required")
	}
	market, err := s.Market(label, operation)
	if err != nil {
		return nil, nil, nil, err
	}
	deps := s.Data.ForMarket(market)
	if deps.Exchange == nil {
		return nil, nil, nil, errs.NewMsg(errs.CodeRunTime, "market %s has no data venue session", market.Label)
	}
	return deps, market, func() {}, nil
}

// dataForSID returns the data dependencies of the market that serves an instrument (data.RuntimeDeps.For). An
// instrument outside every market is still readable from storage through the unscoped dependencies.
func (s *Core) DataForSID(sid int32) (*data.RuntimeDeps, *errs.Error) {
	if s == nil || s.Data == nil {
		return nil, errs.NewMsg(errs.CodeParamRequired, "dev server data dependencies are required")
	}
	if s.Data.Symbols == nil {
		return s.Data, nil
	}
	return s.Data.For(s.Data.Symbols.BySID(sid)), nil
}

func (s *Core) ParsePath(path string) string {
	if s == nil || s.Data == nil || s.Data.Config == nil {
		return path
	}
	return s.Data.Config.ParsePath(path)
}

// sqliteRegistry owns the SQLite pools of this server.
func (s *Core) SqliteRegistry() *sqlitex.Registry {
	s.Lazy.mu.Lock()
	defer s.Lazy.mu.Unlock()
	if s.Lazy.sqlite == nil {
		s.Lazy.sqlite = sqlitex.NewRegistry()
	}
	return s.Lazy.sqlite
}

func (s *Core) Conn() (*ormu.Queries, *sqlitex.TrackedDB, *errs.Error) {
	if s.PubDBPath() == "" {
		return nil, nil, errs.NewMsg(errs.CodeParamRequired, "dev server data directory is required")
	}
	queries, conn, err := ormu.ConnAt(s.Ctx, s.SqliteRegistry(), s.PubDBPath())
	return queries, conn, err
}
