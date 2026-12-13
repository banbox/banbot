package research

import (
	"context"
	"slices"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/data"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/series"

	wdata "github.com/banbox/banbot/web/workspace/data"
)

// Coverage is the stored K-line coverage of one pair and timeframe over the run window.
type Coverage struct {
	SID       int32      `json:"sid,omitempty"`
	Pair      string     `json:"pair"`
	Market    string     `json:"market"` // market label
	Venue     string     `json:"venue"`  // data venue of the market
	Timeframe string     `json:"timeframe"`
	StartMS   int64      `json:"start_ms"`
	EndMS     int64      `json:"end_ms"`
	Gaps      [][2]int64 `json:"gaps,omitempty"`
	Unchecked bool       `json:"unchecked,omitempty"`
}

// BacktestCoverage reports, per pair and run timeframe of the time-series policies, which parts of the
// configured window the stored K-lines cover. complete is false when some pair could not be checked or the
// run selects data the stored ranges do not describe (factor engine, historical coverage, pair filters).
// policies and engines come from the run specification.
func BacktestCoverage(ctx context.Context, deps *data.RuntimeDeps, dataDir string, cfg *config.Config, policies []*config.RunPolicyConfig, engines []string) ([]Coverage, bool) {
	if cfg.TimeRange == nil || cfg.TimeRange.StartMS >= cfg.TimeRange.EndMS || len(cfg.Markets) == 0 || deps == nil {
		return nil, false
	}
	// pairs resolve per policy in the policy's markets, as far as this runtime has them; storage is shared
	if deps.Symbols == nil || deps.Storage == nil || deps.Storage.ValidateConfig(cfg.Database, dataDir) != nil {
		return nil, false
	}
	sess, conn, err := wdata.Conn(ctx, deps)
	if err != nil {
		return nil, false
	}
	defer conn.Release()

	complete := !slices.Contains(engines, config.EngineFactor) && cfg.HistoricalCoverage == nil && len(cfg.PairFilters) == 0 &&
		(cfg.PairMgr == nil || !cfg.PairMgr.ForceFilters)
	start, end := cfg.TimeRange.StartMS, cfg.TimeRange.EndMS
	var rows []Coverage
	type coverageKey struct{ pair, frame string }
	seen := make(map[coverageKey]bool)
	storageFrames := make(map[string]string)
	type symbolRanges struct {
		symbol *orm.Instrument
		market *exgmarket.MarketCtx
		ranges []*orm.SRange
		err    error
	}
	byPair := make(map[string]symbolRanges)
	runtimeMarkets := wdata.Markets(deps)
	for _, policy := range policies {
		if policy.Engine != config.EngineTimeSeries {
			continue
		}
		pairs, frames := policy.Pairs, policy.RunTimeframes
		if len(pairs) == 0 {
			pairs = cfg.Pairs
		}
		if len(frames) == 0 {
			frames = cfg.RunTimeframes
		}
		if len(pairs) == 0 || len(frames) == 0 {
			complete = false
		}
		var labels []string
		for _, label := range cfg.PolicyMarkets(policy) {
			if runtimeMarkets.Get(label) != nil {
				labels = append(labels, label)
			}
		}
		policyKey := strings.Join(labels, ",")
		for _, pair := range pairs {
			if strings.ContainsAny(pair, "*?") {
				complete = false
				continue
			}
			if ctx.Err() != nil {
				return rows, false
			}
			data, cached := byPair[policyKey+"|"+pair]
			if !cached {
				if len(labels) > 0 {
					if market, symbol, findErr := deps.Symbols.FindMarket(pair, labels, cfg.BaseCurrency); findErr == nil {
						data.market = market
						data.symbol, _ = deps.Symbols.ResolveIn(market, symbol)
					}
				}
				if data.symbol != nil {
					data.ranges, data.err = series.On(sess).ListSRangesBySid(ctx, data.symbol.ID)
				}
				byPair[policyKey+"|"+pair] = data
			}
			for _, frame := range frames {
				key := coverageKey{pair, frame}
				if seen[key] {
					continue
				}
				seen[key] = true
				if len(rows) == 200 || ctx.Err() != nil {
					return rows, false
				}
				storageFrame, cached := storageFrames[frame]
				if !cached {
					if tf, err := series.PhysicalKlineStorageTimeframe(frame); err == nil {
						storageFrame = tf
					}
					storageFrames[frame] = storageFrame
				}
				// the bar table of the instrument's own family (bar_<family>_<tf>)
				table := ""
				if data.symbol != nil && storageFrame != "" {
					table = data.symbol.BarTable(storageFrame)
				}
				row := Coverage{Pair: pair, Venue: data.market.DataVenueID(),
					Timeframe: frame, StartMS: start, EndMS: end, Unchecked: data.symbol == nil || data.err != nil || table == ""}
				if data.market != nil {
					row.Market = data.market.Label
				} else if len(labels) == 1 {
					// an unresolved pair of a one-market policy still names the market it was looked up in
					row.Market = labels[0]
					row.Venue = runtimeMarkets.Get(labels[0]).DataVenueID()
				}
				if data.symbol != nil {
					row.SID = data.symbol.ID
				}
				if row.Unchecked {
					complete = false
				} else {
					row.Gaps = CoverageGaps(data.ranges, table, start, end)
				}
				rows = append(rows, row)
			}
		}
	}
	return rows, complete && len(rows) > 0
}

// CoverageGaps lists the parts of [start, end) that no stored range of table covers.
func CoverageGaps(ranges []*orm.SRange, table string, start, end int64) [][2]int64 {
	var covered [][2]int64
	for _, r := range ranges {
		if r.Table == table && r.HasData && r.StartMs < end && r.StopMs > start {
			covered = append(covered, [2]int64{max(start, r.StartMs), min(end, r.StopMs)})
		}
	}
	slices.SortFunc(covered, func(a, b [2]int64) int {
		if a[0] < b[0] {
			return -1
		}
		if a[0] > b[0] {
			return 1
		}
		return 0
	})
	var gaps [][2]int64
	for _, r := range covered {
		if r[0] > start {
			gaps = append(gaps, [2]int64{start, r[0]})
		}
		start = max(start, r[1])
	}
	if start < end {
		gaps = append(gaps, [2]int64{start, end})
	}
	return gaps
}
