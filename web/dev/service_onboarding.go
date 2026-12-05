package dev

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"time"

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
	Code             int             `json:"code"`
	WorkspaceID      string          `json:"workspace_id"`
	DataDir          onboardingState `json:"data_dir"`
	Database         onboardingState `json:"database"`
	MarketData       onboardingState `json:"market_data"`
	Strategy         onboardingState `json:"strategy"`
	Backtest         onboardingState `json:"backtest"`
	SetupOnly        bool            `json:"setup_only,omitempty"`
	Exchange         string          `json:"exchange,omitempty"`
	Market           string          `json:"market,omitempty"`
	LatestBacktestID int64           `json:"latest_backtest_id,omitempty"`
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
		if cfg.Exchange != nil {
			status.Exchange = cfg.Exchange.Name
		}
		status.Market = cfg.MarketType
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
			status.Exchange = draft.expanded("exchange", "name")
			status.Market = draft.expanded("market_type")
			status.Database = onboardingMissing
		}
	}
	if !setupName.MatchString(status.Exchange) {
		status.Exchange = ""
	}
	if !setupName.MatchString(status.Market) {
		status.Market = ""
	}

	probeCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if useRuntimeStorage {
		status.Database, status.MarketData = s.inspectOnboardingMarket(probeCtx, status.Exchange, status.Market)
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

func (s *DevServer) inspectOnboardingMarket(ctx context.Context, exchange, market string) (onboardingState, onboardingState) {
	q, conn, err := s.Data.Storage.Conn(ctx)
	if err != nil {
		return onboardingError, onboardingBlocked
	}
	defer conn.Release()
	if err := conn.Conn().Ping(ctx); err != nil {
		return onboardingError, onboardingBlocked
	}
	if exchange == "" || market == "" {
		return onboardingReady, onboardingBlocked
	}
	symbols, listErr := q.ListSymbols(ctx, exchange)
	if listErr != nil {
		return onboardingReady, onboardingError
	}
	for _, symbol := range symbols {
		if symbol.Market != market {
			continue
		}
		ranges, rangeErr := q.ListSRangesBySid(ctx, symbol.ID)
		if rangeErr != nil {
			return onboardingReady, onboardingError
		}
		for _, span := range ranges {
			if span.HasData && span.StopMs > span.StartMs && strings.HasPrefix(span.Table, "kline_") {
				return onboardingReady, onboardingReady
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
	conn, err := orm.DbLite(orm.DbPub, path, false, 1000)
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
