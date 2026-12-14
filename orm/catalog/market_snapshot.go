package catalog

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	exgvenue "github.com/banbox/banbot/exg/venue"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/storage"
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

// hasConfiguredMarketSnapshotForConfig reports whether `venues.<venue>.market_snapshot` is set for a run mode
// that replays a historical market table.
func hasConfiguredMarketSnapshotForConfig(cfg *config.Config, venue string, runtimeCore *core.State) bool {
	if !marketSnapshotModeFor(runtimeCore) {
		return false
	}
	return storage.VenueOptions(cfg, venue)["market_snapshot"] != nil
}

// HasMarketSnapshot reports whether `venues.<venue>.market_snapshot` is set for a run mode that replays a
// historical market table (a back-test): the snapshot is then the run's explicit rule facts.
func HasMarketSnapshot(cfg *config.Config, venue string, runtimeCore *core.State) bool {
	return hasConfiguredMarketSnapshotForConfig(cfg, venue, runtimeCore)
}

func applyConfiguredMarketSnapshotForConfig(cfg *config.Config, dataDir string, runtimeCore *core.State,
	exchange banexg.Venue, markets banexg.MarketMap,
) *errs.Error {
	if !marketSnapshotModeFor(runtimeCore) || cfg == nil {
		return nil
	}
	options := storage.VenueOptions(cfg, exgvenue.VenueID(exchange))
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
	path := filepath.Join(dataDir, strings.TrimLeft(rawPath, "$@\\/"))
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
	count, err := mergeHistoricalMarketSnapshot(exchange.Info(), exchange, markets, &snapshot)
	if err != nil {
		return errs.New(core.ErrBadConfig, err)
	}
	log.Info("historical market snapshot applied", zap.String("path", rawPath),
		zap.String("sha256", actualHash), zap.Int("markets", count))
	return nil
}

func marketSnapshotModeFor(runtimeCore *core.State) bool {
	return runtimeCore != nil && (runtimeCore.IsBacktest() || runtimeCore.Mode() == core.ModeData)
}

func mergeHistoricalMarketSnapshot(info *banexg.ExgInfo, venue banexg.Venue, markets banexg.MarketMap,
	snapshot *historicalMarketSnapshot,
) (int, error) {
	if info == nil || venue == nil || snapshot == nil || len(snapshot.Markets) == 0 {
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
	// Check the capability before touching markets, so a venue that cannot install a snapshot leaves the
	// caller's map as it was.
	setter, ok := exgvenue.Capability[banexg.MarketSetter](venue)
	if !ok {
		return 0, fmt.Errorf("venue %s cannot install a market snapshot", info.ID)
	}
	clear(markets)
	for symbol, market := range frozen {
		markets[symbol] = market
	}
	setter.SetMarkets(markets)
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

// EncodeMarketSnapshot is the file content `venues.<venue>.market_snapshot` reads for markets of one venue and
// market type, and its sha256 (`market_snapshot_sha256`).
func EncodeMarketSnapshot(venue, marketType string, markets banexg.MarketMap) (data []byte, sum string, err error) {
	if len(markets) == 0 {
		return nil, "", fmt.Errorf("no markets to export for venue %s type %s", venue, marketType)
	}
	data, err = json.MarshalIndent(historicalMarketSnapshot{Exchange: venue, MarketType: marketType, Markets: markets}, "", " ")
	if err != nil {
		return nil, "", err
	}
	return data, fmt.Sprintf("%x", sha256.Sum256(data)), nil
}
