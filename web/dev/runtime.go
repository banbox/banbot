package dev

import (
	"context"
	"maps"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/banbox/banbot/cliui"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/orm/sqlitex"
	"github.com/banbox/banbot/web/connect"
	"github.com/banbox/banbot/web/scriptmcp"
	"github.com/banbox/banbot/web/wshub"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

// DevServer owns mutable developer-web state for one configured runtime.
// Route migration can bind existing handlers to this instance incrementally.
type DevServer struct {
	Data         *data.RuntimeDeps
	configPaths  []string
	agentWrite   bool
	setupOnly    bool
	setupArgs    *config.CmdArgs
	webBasic     bool
	mcpURL       string
	researchRoot string

	// lazy holds per-server state built on first use (no process-wide caches).
	lazy struct {
		mu      sync.Mutex
		script  *scriptmcp.Env
		connect *connect.Service
		sqlite  *sqlitex.Registry
	}

	maintenance       DataToolsRunner
	backtestPreflight func(*config.RunSpec) error
	inspectBacktest   func(*config.RunSpec) (*BacktestInspection, error)
	deployment        deploymentService
	packages          packageService
	mcpWrites         mcpIdem

	ctx             context.Context
	cancel          context.CancelFunc
	wg              sync.WaitGroup
	notify          chan *ormu.Task
	taskMu          sync.Mutex
	runningBtTasks  map[int64]*exec.Cmd
	taskStatusCache map[int64]*taskStatusInfo
	ordersMu        sync.Mutex
	cacheOrders     []*ormo.InOutOrder
	cachePath       string
	dataTools       DataToolsManager
	factorResearch  factorResearchService
	draftSecrets    backtestDraftSecrets

	wsMu     sync.RWMutex
	stopped  atomic.Bool
	status   ServerStatus
	wsHub    *wshub.Hub[string]
	buildMu  sync.Mutex
	fileOpMu sync.Mutex
}

// DataToolsRunner owns maintenance execution outside the web package.
type DataToolsRunner func(context.Context, *data.RuntimeDeps, *DataToolsArgs, *cliui.StagedPrg) *errs.Error

// DevDeps is the typed construction contract supplied by the entry layer.
type DevDeps struct {
	Data        *data.RuntimeDeps
	ConfigPaths []string
	SetupOnly   bool
	SetupArgs   *config.CmdArgs
	Maintenance DataToolsRunner
	// BacktestPreflight validates engine configuration without opening services.
	BacktestPreflight func(*config.RunSpec) error
	InspectBacktest   func(*config.RunSpec) (*BacktestInspection, error)
	DeploymentConfig  *config.RunSpec
	InspectPaper      func(context.Context, *config.RunSpec, string) []DeployCheck
}

func NewDevServer(deps DevDeps) (*DevServer, *errs.Error) {
	if deps.Data == nil || deps.Data.Config == nil || deps.Data.Config.DataDir == "" {
		return nil, errs.NewMsg(errs.CodeParamRequired, "dev runtime configuration and data directory are required")
	}
	if !deps.SetupOnly && (deps.Data.Storage == nil || deps.Data.Symbols == nil || deps.Data.Core == nil || deps.Data.Clock == nil || deps.Data.Catalog == nil || deps.Data.Markets.Len() == 0) {
		return nil, errs.NewMsg(errs.CodeParamRequired, "complete dev runtime dependencies are required")
	}
	return newDevServer(deps), nil
}

func newDevServer(deps DevDeps) *DevServer {
	parent := context.Background()
	if deps.Data != nil && deps.Data.Core != nil {
		parent = deps.Data.Core.Context()
	}
	ctx, cancel := context.WithCancel(parent)
	var setupArgs *config.CmdArgs
	if deps.SetupArgs != nil {
		copied := *deps.SetupArgs
		copied.Configs = slices.Clone(copied.Configs)
		copied.ExplicitFlags = maps.Clone(copied.ExplicitFlags)
		copied.Pairs = slices.Clone(copied.Pairs)
		copied.TimeFrames = slices.Clone(copied.TimeFrames)
		copied.Tables = slices.Clone(copied.Tables)
		setupArgs = &copied
	}
	return &DevServer{Data: deps.Data,
		configPaths: append([]string(nil), deps.ConfigPaths...),
		setupOnly:   deps.SetupOnly,
		setupArgs:   setupArgs,
		maintenance: deps.Maintenance, backtestPreflight: deps.BacktestPreflight, ctx: ctx, cancel: cancel,
		inspectBacktest: deps.InspectBacktest,
		deployment:      deploymentService{base: deps.DeploymentConfig, inspect: deps.InspectPaper},
		notify:          make(chan *ormu.Task, 100), runningBtTasks: make(map[int64]*exec.Cmd), taskStatusCache: make(map[int64]*taskStatusInfo), wsHub: wshub.New[string](wshub.Options{})}
}

func (s *DevServer) PubDBPath() string {
	if s == nil || s.Data == nil || s.Data.Config == nil {
		return ""
	}
	return filepath.Join(s.Data.Config.DataDir, ormu.DBName+".db")
}

func (s *DevServer) DataDir() string {
	if s == nil || s.Data == nil || s.Data.Config == nil {
		return ""
	}
	return s.Data.Config.DataDir
}

func (s *DevServer) StrategyDir() string {
	if s == nil || s.Data == nil || s.Data.Config == nil {
		return ""
	}
	return s.Data.Config.StrategyDir
}

func (s *DevServer) BacktestDir() string { return filepath.Join(s.DataDir(), "backtest") }

func (s *DevServer) logger() *zap.Logger {
	if s == nil || s.Data == nil || s.Data.Core == nil {
		return log.L()
	}
	return s.Data.Core.Log()
}

func (s *DevServer) symbols() *orm.Catalog {
	if s != nil && s.Data != nil {
		return s.Data.Symbols
	}
	return nil
}

func dataConnFor(ctx context.Context, deps *data.RuntimeDeps) (*orm.Queries, *pgxpool.Conn, *errs.Error) {
	if deps == nil || deps.Storage == nil {
		return nil, nil, errs.NewMsg(errs.CodeParamRequired, "dev server storage is required")
	}
	sess, conn, err := deps.Storage.Conn(ctx)
	if err != nil {
		return nil, nil, err
	}
	return sess.WithSeriesCatalog(deps.Symbols).WithExchange(deps.Exchange), conn, nil
}

// markets are the markets of the dev runtime (label order), nil for a setup-only server.
func (s *DevServer) markets() *exg.Markets {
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
func (s *DevServer) marketRefs() []core.MarketRef {
	refs := []core.MarketRef{}
	if markets := s.markets(); markets.Len() > 0 {
		refs = markets.Refs()
	}
	return refs
}

// configMarketRefs describes the markets of a configuration (label order) in the shape core.State reports them.
func configMarketRefs(cfg *config.Config) []core.MarketRef {
	refs := []core.MarketRef{}
	if cfg == nil {
		return refs
	}
	for _, label := range cfg.MarketLabels() {
		market := cfg.Markets[label]
		if market == nil {
			continue
		}
		refs = append(refs, core.MarketRef{Label: label, Profile: market.Profile, DataVenue: market.DataVenue(),
			TradeVenue: market.TradeVenue(), Type: market.Type})
	}
	return refs
}

// configDataSource is the flat data-source evidence of a configuration shown beside a report or a draft: the
// market labels and their data venues (comma separated, label order) and the data namespace.
func configDataSource(cfg *config.Config, namespace any) map[string]any {
	var labels, venues []string
	for _, ref := range configMarketRefs(cfg) {
		labels = append(labels, ref.Label)
		if !slices.Contains(venues, ref.DataVenue) {
			venues = append(venues, ref.DataVenue)
		}
	}
	return map[string]any{"markets": strings.Join(labels, ","), "venues": strings.Join(venues, ","), "namespace": namespace}
}

// marketSymbols lists the instruments of the named markets of the runtime by canonical symbol (no label = every
// market). Labels the runtime does not have are skipped.
func (s *DevServer) marketSymbols(labels ...string) map[string]*orm.Instrument {
	res := make(map[string]*orm.Instrument)
	symbols := s.symbols()
	if symbols == nil {
		return res
	}
	for _, market := range s.markets().List() {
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
func (s *DevServer) market(label, operation string) (*exg.MarketCtx, *errs.Error) {
	return s.markets().Pick(operation, label, "the market parameter")
}

// dataFor returns the data dependencies scoped to one market of the runtime (its data venue), selected as in
// market. The cleanup function is kept for callers that hold the view for the duration of a task.
func (s *DevServer) dataFor(_ context.Context, label, operation string) (*data.RuntimeDeps, *exg.MarketCtx, func(), *errs.Error) {
	if s == nil || s.Data == nil {
		return nil, nil, nil, errs.NewMsg(errs.CodeParamRequired, "dev server data dependencies are required")
	}
	market, err := s.market(label, operation)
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
func (s *DevServer) dataForSID(sid int32) (*data.RuntimeDeps, *errs.Error) {
	if s == nil || s.Data == nil {
		return nil, errs.NewMsg(errs.CodeParamRequired, "dev server data dependencies are required")
	}
	if s.Data.Symbols == nil {
		return s.Data, nil
	}
	return s.Data.For(s.Data.Symbols.BySID(sid)), nil
}

func (s *DevServer) ParsePath(path string) string {
	if s == nil || s.Data == nil || s.Data.Config == nil {
		return path
	}
	return s.Data.Config.ParsePath(path)
}

// sqliteRegistry owns the SQLite pools of this server.
func (s *DevServer) sqliteRegistry() *sqlitex.Registry {
	s.lazy.mu.Lock()
	defer s.lazy.mu.Unlock()
	if s.lazy.sqlite == nil {
		s.lazy.sqlite = sqlitex.NewRegistry()
	}
	return s.lazy.sqlite
}

func (s *DevServer) Conn() (*ormu.Queries, *sqlitex.TrackedDB, *errs.Error) {
	if s.PubDBPath() == "" {
		return nil, nil, errs.NewMsg(errs.CodeParamRequired, "dev server data directory is required")
	}
	queries, conn, err := ormu.ConnAt(s.sqliteRegistry(), s.PubDBPath())
	return queries, conn, err
}

func (s *DevServer) Stop() {
	if s == nil {
		return
	}
	// Maintenance admission registers in the wait group under this lock.
	s.dataTools.runningMux.Lock()
	firstStop := s.stopped.CompareAndSwap(false, true)
	s.dataTools.runningMux.Unlock()
	if !firstStop {
		return
	}
	if s.cancel != nil {
		s.cancel()
	}
	s.deployment.runs.Close()
	s.wsHub.Close()
}
func (s *DevServer) Join() {
	if s != nil {
		s.wg.Wait()
		s.sqliteRegistry().Close()
	}
}
