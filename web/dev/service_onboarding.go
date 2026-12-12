package dev

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/strat"
	"github.com/gofiber/fiber/v2"
)

type onboardingState string

const (
	onboardingReady   onboardingState = "ready"
	onboardingMissing onboardingState = "missing"
	onboardingError   onboardingState = "error"
	onboardingBlocked onboardingState = "blocked"
)

type onboardingStatus struct {
	Code        int             `json:"code"`
	WorkspaceID string          `json:"workspace_id"`
	DataDir     onboardingState `json:"data_dir"`
	Database    onboardingState `json:"database"`
	MarketData  onboardingState `json:"market_data"`
	Strategy    onboardingState `json:"strategy"`
	Backtest    onboardingState `json:"backtest"`
	SetupOnly   bool            `json:"setup_only,omitempty"`
	// Markets are the configured markets (label, profile, data venue, trading venue, venue market type).
	Markets          []core.MarketRef `json:"markets,omitempty"`
	LatestBacktestID int64            `json:"latest_backtest_id,omitempty"`
}

func (s *DevServer) regOnboardingAPI(api fiber.Router) {
	api.Get("/onboarding/status", setupSameOrigin, func(c *fiber.Ctx) error {
		return c.JSON(s.inspectOnboarding(c.UserContext()))
	})
}

func (s *DevServer) inspectOnboarding(ctx context.Context) onboardingStatus {
	dir := s.DataDir()
	workspace := sha256.Sum256([]byte(filepath.Clean(dir)))
	status := onboardingStatus{
		Code: fiber.StatusOK, WorkspaceID: hex.EncodeToString(workspace[:]), SetupOnly: s.setupOnly,
		DataDir: onboardingMissing, Database: onboardingError, MarketData: onboardingBlocked,
		Strategy: onboardingMissing, Backtest: onboardingBlocked,
	}
	if dir != "" {
		info, err := os.Stat(dir)
		switch {
		case err == nil && info.IsDir():
			status.DataDir = onboardingReady
		case !os.IsNotExist(err):
			status.DataDir = onboardingError
		}
	}
	definitions, _ := runner.DefinitionCatalog()
	if len(strat.SnapshotStrategyFactories()) > 0 || len(definitions) > 0 {
		status.Strategy = onboardingReady
	}
	var databaseURL string
	cfg := s.Data.Config.View()
	if cfg != nil {
		status.Markets = configMarketRefs(cfg)
		if cfg.Database == nil {
			status.Database = onboardingMissing
		} else {
			databaseURL = cfg.Database.Url
		}
	}
	useRuntimeStorage := s.Data.Storage != nil
	if s.setupOnly {
		if draft, err := s.loadSetupDraft(); err == nil {
			savedURL := draft.expanded("database", "url")
			useRuntimeStorage = useRuntimeStorage && databaseURL == savedURL
			databaseURL = savedURL
			status.Markets = draft.marketRefs()
			status.Database = onboardingMissing
		}
	}
	status.Markets = slices.DeleteFunc(status.Markets, func(ref core.MarketRef) bool {
		return !setupName.MatchString(ref.DataVenue) || (ref.Type != "" && !setupName.MatchString(ref.Type))
	})

	probeCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if useRuntimeStorage {
		status.Database, status.MarketData = s.inspectOnboardingMarket(probeCtx, status.Markets)
	} else if databaseURL != "" {
		status.Database = onboardingError
		select {
		case setupDBProbes <- struct{}{}:
			if probeSetupDatabase(probeCtx, databaseURL) == "" {
				status.Database = onboardingReady
			}
			<-setupDBProbes
		case <-probeCtx.Done():
		}
	}
	if status.DataDir == onboardingReady {
		status.Backtest, status.LatestBacktestID = s.inspectOnboardingBacktest(ctx)
	}
	return status
}

// inspectOnboardingMarket reports the database state and whether any configured market has stored K-lines. An
// instrument counts for a market when it is listed on the market's data venue and its contract form is listed under the market's venue market type `type`.
func (s *DevServer) inspectOnboardingMarket(ctx context.Context, markets []core.MarketRef) (onboardingState, onboardingState) {
	q, conn, err := s.Data.Storage.Conn(ctx)
	if err != nil {
		return onboardingError, onboardingBlocked
	}
	defer conn.Release()
	if err := conn.Conn().Ping(ctx); err != nil {
		return onboardingError, onboardingBlocked
	}
	if len(markets) == 0 {
		return onboardingReady, onboardingBlocked
	}
	for _, market := range markets {
		symbols, listErr := q.ListInstruments(ctx, market.DataVenue)
		if listErr != nil {
			return onboardingReady, onboardingError
		}
		for _, symbol := range symbols {
			if market.Type != "" && exg.MarketTypeOf(symbol.Kind, symbol.Inverse) != market.Type {
				continue
			}
			ranges, rangeErr := q.ListSRangesBySid(ctx, symbol.ID)
			if rangeErr != nil {
				return onboardingReady, onboardingError
			}
			for _, span := range ranges {
				if span.HasData && span.StopMs > span.StartMs && orm.IsBarTable(span.Table) {
					return onboardingReady, onboardingReady
				}
			}
		}
	}
	return onboardingReady, onboardingMissing
}

func (s *DevServer) inspectOnboardingBacktest(ctx context.Context) (onboardingState, int64) {
	path := s.PubDBPath()
	if _, err := os.Stat(path); os.IsNotExist(err) {
		return onboardingMissing, 0
	} else if err != nil {
		return onboardingError, 0
	}
	conn, err := ormu.OpenAt(ctx, s.sqliteRegistry(), path, false, 1000)
	if err != nil {
		return onboardingError, 0
	}
	defer conn.Close()
	tasks, err := ormu.New(conn).FindTasks(ctx, ormu.FindTasksParams{Mode: "backtest", Limit: 1})
	if err != nil {
		return onboardingError, 0
	}
	if len(tasks) == 0 {
		return onboardingMissing, 0
	}
	return onboardingReady, tasks[0].ID
}
