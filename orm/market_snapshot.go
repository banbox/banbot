package orm

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

type historicalMarketSnapshot struct {
	Exchange   string           `json:"exchange"`
	MarketType string           `json:"market_type"`
	Markets    banexg.MarketMap `json:"markets"`
}

func hasConfiguredMarketSnapshot(exchange banexg.BanExchange) bool {
	return hasConfiguredMarketSnapshotWithRuntime(nil, nil, exchange)
}

func applyConfiguredMarketSnapshot(exchange banexg.BanExchange, markets banexg.MarketMap) *errs.Error {
	return applyConfiguredMarketSnapshotWithRuntime(nil, nil, exchange, markets)
}

// hasConfiguredMarketSnapshotWithRuntime reports whether an explicit runtime
// configured a historical market snapshot. A nil snapshot/core pair is the
// legacy facade and intentionally reads the process configuration.
func hasConfiguredMarketSnapshotWithRuntime(snapshot *config.Snapshot, runtimeCore *core.State, exchange banexg.BanExchange) bool {
	if snapshot == nil {
		return hasConfiguredMarketSnapshotForConfig(DefaultConfig(), exg.VenueID(exchange), nil, false)
	}
	return hasConfiguredMarketSnapshotForConfig(snapshot.View(), exg.VenueID(exchange), runtimeCore, true)
}

// hasConfiguredMarketSnapshotForConfig reports whether `venues.<venue>.market_snapshot` is set for a run mode
// that replays a historical market table.
func hasConfiguredMarketSnapshotForConfig(cfg *config.Config, venue string, runtimeCore *core.State, explicit bool) bool {
	if !marketSnapshotModeFor(runtimeCore, explicit) {
		return false
	}
	return venueOptions(cfg, venue)["market_snapshot"] != nil
}

// HasMarketSnapshot reports whether `venues.<venue>.market_snapshot` is set for a run mode that replays a
// historical market table (a back-test): the snapshot is then the run's explicit rule facts.
func HasMarketSnapshot(cfg *config.Config, venue string, runtimeCore *core.State) bool {
	return hasConfiguredMarketSnapshotForConfig(cfg, venue, runtimeCore, true)
}

// applyConfiguredMarketSnapshotWithRuntime applies the snapshot owned by an
// explicit runtime. It keeps path resolution and validation tied to the same
// configuration snapshot as the market request; legacy callers use nil args.
func applyConfiguredMarketSnapshotWithRuntime(snapshot *config.Snapshot, runtimeCore *core.State,
	exchange banexg.BanExchange, markets banexg.MarketMap,
) *errs.Error {
	if snapshot == nil {
		return applyConfiguredMarketSnapshotForConfig(DefaultConfig(), config.GetDataDir(), nil, false, exchange, markets)
	}
	return applyConfiguredMarketSnapshotForConfig(snapshot.View(), snapshot.DataDir, runtimeCore, true, exchange, markets)
}

func applyConfiguredMarketSnapshotForConfig(cfg *config.Config, dataDir string, runtimeCore *core.State,
	explicit bool, exchange banexg.BanExchange, markets banexg.MarketMap,
) *errs.Error {
	if !marketSnapshotModeFor(runtimeCore, explicit) || cfg == nil {
		return nil
	}
	options := venueOptions(cfg, exg.VenueID(exchange))
	rawPath, _ := options["market_snapshot"].(string)
	if rawPath == "" {
		return nil
	}
	if strings.TrimSpace(dataDir) == "" {
		return errs.NewMsg(core.ErrBadConfig, "BanDataDir is required for a configured market snapshot")
	}
	expectedHash, _ := options["market_snapshot_sha256"].(string)
	if decoded, err := hex.DecodeString(expectedHash); err != nil || len(decoded) != sha256.Size {
		return errs.NewMsg(core.ErrBadConfig, "market_snapshot_sha256 is required")
	}
	if !strings.HasPrefix(rawPath, "@") {
		return errs.NewMsg(core.ErrBadConfig, "market_snapshot must use a BanDataDir-relative @ path")
	}
	path := rawPath
	if explicit {
		path = filepath.Join(dataDir, strings.TrimLeft(rawPath, "$@\\/"))
	} else {
		path = config.ParsePath(rawPath)
	}
	root, err := filepath.EvalSymlinks(filepath.Clean(dataDir))
	if err != nil {
		return errs.New(core.ErrIOReadFail, err)
	}
	resolved, err := filepath.EvalSymlinks(filepath.Clean(path))
	if err != nil {
		return errs.New(core.ErrIOReadFail, err)
	}
	rel, err := filepath.Rel(root, resolved)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return errs.NewMsg(core.ErrBadConfig, "market_snapshot escapes BanDataDir")
	}
	data, err := os.ReadFile(resolved)
	if err != nil {
		return errs.New(core.ErrIOReadFail, err)
	}
	actualHash := fmt.Sprintf("%x", sha256.Sum256(data))
	if actualHash != expectedHash {
		return errs.NewMsg(core.ErrBadConfig, "market_snapshot_sha256 mismatch")
	}
	var snapshot historicalMarketSnapshot
	if err = json.Unmarshal(data, &snapshot); err != nil {
		return errs.New(errs.CodeUnmarshalFail, err)
	}
	count, err := mergeHistoricalMarketSnapshot(exchange.Info(), exg.GetMarketStore(exchange), markets, &snapshot)
	if err != nil {
		return errs.New(core.ErrBadConfig, err)
	}
	log.Info("historical market snapshot applied", zap.String("path", rawPath),
		zap.String("sha256", actualHash), zap.Int("markets", count))
	return nil
}

func marketSnapshotMode() bool {
	return marketSnapshotModeFor(nil, false)
}

func marketSnapshotModeFor(runtimeCore *core.State, explicit bool) bool {
	if explicit {
		return runtimeCore != nil && (runtimeCore.BackTestMode || runtimeCore.RunMode == core.RunModeData)
	}
	mode := currentDefaultRun().Mode
	return mode == core.RunModeBackTest || mode == core.RunModeData
}

func mergeHistoricalMarketSnapshot(info *banexg.ExgInfo, store *banexg.MarketStore, markets banexg.MarketMap,
	snapshot *historicalMarketSnapshot,
) (int, error) {
	if info == nil || store == nil || snapshot == nil || len(snapshot.Markets) == 0 {
		return 0, fmt.Errorf("market snapshot is empty")
	}
	if snapshot.Exchange != info.ID || snapshot.MarketType != info.MarketType {
		return 0, fmt.Errorf("market snapshot identity mismatch")
	}
	frozen := make(banexg.MarketMap, len(snapshot.Markets))
	for symbol, historical := range snapshot.Markets {
		if historical == nil || historical.Symbol != symbol || historical.ID == "" || historical.Precision == nil {
			return 0, fmt.Errorf("market snapshot has invalid market %s", symbol)
		}
		marketType := historicalMarketType(historical)
		if marketType != info.MarketType {
			return 0, fmt.Errorf("market snapshot market %s has type %s, want %s", symbol, marketType, info.MarketType)
		}
		frozen[symbol] = cloneHistoricalMarket(historical, marketType)
	}
	clear(markets)
	for symbol, market := range frozen {
		markets[symbol] = market
	}
	rebuildMarketIndexes(store, markets)
	return len(frozen), nil
}

func cloneHistoricalMarket(historical *banexg.Market, marketType string) *banexg.Market {
	copy := *historical
	copy.Type = marketType
	precision := *historical.Precision
	if precision.ModeAmount == 0 {
		precision.ModeAmount = banexg.PrecModeDecimalPlace
	}
	if precision.ModePrice == 0 {
		precision.ModePrice = banexg.PrecModeDecimalPlace
	}
	if precision.ModeBase == 0 {
		precision.ModeBase = banexg.PrecModeDecimalPlace
	}
	if precision.ModeQuote == 0 {
		precision.ModeQuote = banexg.PrecModeDecimalPlace
	}
	copy.Precision = &precision
	copy.Sessions = slices.Clone(historical.Sessions)
	return &copy
}

func historicalMarketType(market *banexg.Market) string {
	switch {
	case market.Linear:
		return banexg.MarketLinear
	case market.Inverse:
		return banexg.MarketInverse
	case market.Option:
		return banexg.MarketOption
	case market.Spot:
		return banexg.MarketSpot
	default:
		return market.Type
	}
}

func rebuildMarketIndexes(info *banexg.MarketStore, markets banexg.MarketMap) {
	byID := make(banexg.MarketArrMap)
	for _, market := range markets {
		byID[market.ID] = append(byID[market.ID], market)
	}
	info.MarketsLock.Lock()
	info.MarketsByIdLock.Lock()
	info.Markets = markets
	info.MarketsById = byID
	info.MarketsByIdLock.Unlock()
	info.MarketsLock.Unlock()
}
