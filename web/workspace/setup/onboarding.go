package setup

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/web/workspace/report"
)

type OnboardingState string

const (
	OnboardingReady   OnboardingState = "ready"
	OnboardingMissing OnboardingState = "missing"
	OnboardingError   OnboardingState = "error"
	OnboardingBlocked OnboardingState = "blocked"
)

type OnboardingStatus struct {
	Code        int             `json:"code"`
	WorkspaceID string          `json:"workspace_id"`
	DataDir     OnboardingState `json:"data_dir"`
	Database    OnboardingState `json:"database"`
	MarketData  OnboardingState `json:"market_data"`
	Strategy    OnboardingState `json:"strategy"`
	Backtest    OnboardingState `json:"backtest"`
	SetupOnly   bool            `json:"setup_only,omitempty"`
	// SetupReason says why a setup-only server could not start fully.
	SetupReason string `json:"setup_reason,omitempty"`
	// Markets are the configured markets (label, profile, data venue, trading venue, venue market type).
	Markets          []core.MarketRef `json:"markets,omitempty"`
	LatestBacktestID int64            `json:"latest_backtest_id,omitempty"`
}

// MarketRefs describes the markets of a configuration (label order) in the shape core.State reports them.
func MarketRefs(cfg *config.Config) []core.MarketRef {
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

// Onboarding inspects first-run readiness: data directory, database, market data, strategy and first backtest.
func (s *Service) Onboarding(ctx context.Context) OnboardingStatus {
	dir := s.DataDir()
	workspace := sha256.Sum256([]byte(filepath.Clean(dir)))
	status := OnboardingStatus{
		Code: 200, WorkspaceID: hex.EncodeToString(workspace[:]), SetupOnly: s.SetupOnly, SetupReason: s.SetupReason,
		DataDir: OnboardingMissing, Database: OnboardingError, MarketData: OnboardingBlocked,
		Strategy: OnboardingMissing, Backtest: OnboardingBlocked,
	}
	if dir != "" {
		info, err := os.Stat(dir)
		switch {
		case err == nil && info.IsDir():
			status.DataDir = OnboardingReady
		case !os.IsNotExist(err):
			status.DataDir = OnboardingError
		}
	}
	definitions, _ := runner.DefinitionCatalog()
	if len(strat.SnapshotStrategyFactories()) > 0 || len(definitions) > 0 {
		status.Strategy = OnboardingReady
	}
	var databaseURL string
	var cfg *config.Config
	if s.Running != nil {
		cfg = s.Running()
	}
	if cfg != nil {
		status.Markets = MarketRefs(cfg)
		if cfg.Database == nil {
			status.Database = OnboardingMissing
		} else {
			databaseURL = cfg.Database.Url
		}
	}
	useRuntimeStorage := s.Storage != nil
	if s.SetupOnly {
		if draft, err := s.LoadDraft(); err == nil {
			savedURL := draft.expanded("database", "url")
			useRuntimeStorage = useRuntimeStorage && databaseURL == savedURL
			databaseURL = savedURL
			status.Markets = draft.marketRefs()
			status.Database = OnboardingMissing
		}
	}
	status.Markets = slices.DeleteFunc(status.Markets, func(ref core.MarketRef) bool {
		return !namePattern.MatchString(ref.DataVenue) || (ref.Type != "" && !namePattern.MatchString(ref.Type))
	})

	probeCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if useRuntimeStorage {
		status.Database, status.MarketData = s.InspectMarkets(probeCtx, status.Markets)
	} else if databaseURL != "" {
		status.Database = OnboardingError
		select {
		case dbProbes <- struct{}{}:
			if ProbeDatabase(probeCtx, databaseURL) == "" {
				status.Database = OnboardingReady
			}
			<-dbProbes
		case <-probeCtx.Done():
		}
	}
	if status.DataDir == OnboardingReady {
		status.Backtest, status.LatestBacktestID = s.inspectOnboardingBacktest(ctx)
	}
	return status
}

// InspectMarkets reports the database state and whether any configured market has stored K-lines. An
// instrument counts for a market when it is listed on the market's data venue and its contract form is
// listed under the market's venue market type `type`.
func (s *Service) InspectMarkets(ctx context.Context, markets []core.MarketRef) (OnboardingState, OnboardingState) {
	q, conn, err := s.Storage.Conn(ctx)
	if err != nil {
		return OnboardingError, OnboardingBlocked
	}
	defer conn.Release()
	if err := conn.Conn().Ping(ctx); err != nil {
		return OnboardingError, OnboardingBlocked
	}
	if len(markets) == 0 {
		return OnboardingReady, OnboardingBlocked
	}
	for _, market := range markets {
		symbols, listErr := catalog.On(q).ListInstruments(ctx, market.DataVenue)
		if listErr != nil {
			return OnboardingReady, OnboardingError
		}
		for _, symbol := range symbols {
			if market.Type != "" && exgmarket.MarketTypeOf(symbol.Kind, symbol.Inverse) != market.Type {
				continue
			}
			ranges, rangeErr := series.On(q).ListSRangesBySid(ctx, symbol.ID)
			if rangeErr != nil {
				return OnboardingReady, OnboardingError
			}
			for _, span := range ranges {
				if span.HasData && span.StopMs > span.StartMs && orm.IsBarTable(span.Table) {
					return OnboardingReady, OnboardingReady
				}
			}
		}
	}
	return OnboardingReady, OnboardingMissing
}

func (s *Service) inspectOnboardingBacktest(ctx context.Context) (OnboardingState, int64) {
	path := ""
	if s.PubDBPath != nil {
		path = s.PubDBPath()
	}
	if _, err := os.Stat(path); os.IsNotExist(err) {
		return OnboardingMissing, 0
	} else if err != nil {
		return OnboardingError, 0
	}
	conn, err := ormu.OpenAt(ctx, s.SQLite(), path, false, 1000)
	if err != nil {
		return OnboardingError, 0
	}
	defer conn.Close()
	tasks, err := ormu.New(conn).FindTasks(ctx, ormu.FindTasksParams{Mode: "backtest", Limit: onboardingBacktestScan})
	if err != nil {
		return OnboardingError, 0
	}
	for _, task := range tasks {
		// a run that processed no candle is not a backtest to build on
		if report.NoDataOf(task) == nil {
			return OnboardingReady, task.ID
		}
	}
	return OnboardingMissing, 0
}

// onboardingBacktestScan bounds the newest tasks searched for a usable backtest.
const onboardingBacktestScan = 50
