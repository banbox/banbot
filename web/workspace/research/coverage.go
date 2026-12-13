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

	sc := &coverageScan{
		ctx: ctx, deps: deps, cfg: cfg,
		complete: !slices.Contains(engines, config.EngineFactor) && cfg.HistoricalCoverage == nil && len(cfg.PairFilters) == 0 &&
			(cfg.PairMgr == nil || !cfg.PairMgr.ForceFilters),
		start: cfg.TimeRange.StartMS, end: cfg.TimeRange.EndMS,
		seen:           make(map[coverageKey]bool),
		storageFrames:  make(map[string]string),
		byPair:         make(map[string]symbolRanges),
		runtimeMarkets: wdata.Markets(deps),
		listRanges: func(sid int32) ([]*orm.SRange, error) {
			return series.On(sess).ListSRangesBySid(ctx, sid)
		},
	}
	for _, policy := range policies {
		if policy.Engine != config.EngineTimeSeries {
			continue
		}
		if !sc.scanPolicy(policy) {
			return sc.rows, false
		}
	}
	return sc.rows, sc.complete && len(sc.rows) > 0
}

type coverageKey struct{ pair, frame string }

// symbolRanges is the resolved instrument of a pair with its stored ranges.
type symbolRanges struct {
	symbol *orm.Instrument
	market *exgmarket.MarketCtx
	ranges []*orm.SRange
	err    error
}

// coverageScan is the state of one BacktestCoverage run.
type coverageScan struct {
	ctx            context.Context
	deps           *data.RuntimeDeps
	cfg            *config.Config
	complete       bool
	start, end     int64
	rows           []Coverage
	seen           map[coverageKey]bool
	storageFrames  map[string]string
	byPair         map[string]symbolRanges
	runtimeMarkets *exgmarket.Markets
	listRanges     func(sid int32) ([]*orm.SRange, error)
}

// scanPolicy appends the coverage rows of one policy's pairs and timeframes. It reports false when the scan
// must stop early (cancelled context or row cap), in which case the result is incomplete.
func (sc *coverageScan) scanPolicy(policy *config.RunPolicyConfig) bool {
	cfg := sc.cfg
	pairs, frames := policy.Pairs, policy.RunTimeframes
	if len(pairs) == 0 {
		pairs = cfg.Pairs
	}
	if len(frames) == 0 {
		frames = cfg.RunTimeframes
	}
	if len(pairs) == 0 || len(frames) == 0 {
		sc.complete = false
	}
	var labels []string
	for _, label := range cfg.PolicyMarkets(policy) {
		if sc.runtimeMarkets.Get(label) != nil {
			labels = append(labels, label)
		}
	}
	policyKey := strings.Join(labels, ",")
	for _, pair := range pairs {
		if strings.ContainsAny(pair, "*?") {
			sc.complete = false
			continue
		}
		if sc.ctx.Err() != nil {
			return false
		}
		pd := sc.pairData(policyKey, labels, pair)
		for _, frame := range frames {
			key := coverageKey{pair, frame}
			if sc.seen[key] {
				continue
			}
			sc.seen[key] = true
			if len(sc.rows) == 200 || sc.ctx.Err() != nil {
				return false
			}
			sc.rows = append(sc.rows, sc.coverageRow(pair, frame, labels, pd))
		}
	}
	return true
}

// pairData resolves a pair in the policy's markets and loads its stored ranges once per policy markets and pair.
func (sc *coverageScan) pairData(policyKey string, labels []string, pair string) symbolRanges {
	cacheKey := policyKey + "|" + pair
	pd, cached := sc.byPair[cacheKey]
	if cached {
		return pd
	}
	if len(labels) > 0 {
		if market, symbol, findErr := sc.deps.Symbols.FindMarket(pair, labels, sc.cfg.BaseCurrency); findErr == nil {
			pd.market = market
			pd.symbol, _ = sc.deps.Symbols.ResolveIn(market, symbol)
		}
	}
	if pd.symbol != nil {
		pd.ranges, pd.err = sc.listRanges(pd.symbol.ID)
	}
	sc.byPair[cacheKey] = pd
	return pd
}

// storageFrame is the physical storage timeframe of a run timeframe ("" when it has none).
func (sc *coverageScan) storageFrame(frame string) string {
	storageFrame, cached := sc.storageFrames[frame]
	if !cached {
		if tf, err := series.PhysicalKlineStorageTimeframe(frame); err == nil {
			storageFrame = tf
		}
		sc.storageFrames[frame] = storageFrame
	}
	return storageFrame
}

// coverageRow builds the coverage row of one pair and timeframe, marking the scan incomplete when unchecked.
func (sc *coverageScan) coverageRow(pair, frame string, labels []string, pd symbolRanges) Coverage {
	storageFrame := sc.storageFrame(frame)
	// the bar table of the instrument's own family (bar_<family>_<tf>)
	table := ""
	if pd.symbol != nil && storageFrame != "" {
		table = pd.symbol.BarTable(storageFrame)
	}
	row := Coverage{Pair: pair, Venue: pd.market.DataVenueID(),
		Timeframe: frame, StartMS: sc.start, EndMS: sc.end, Unchecked: pd.symbol == nil || pd.err != nil || table == ""}
	if pd.market != nil {
		row.Market = pd.market.Label
	} else if len(labels) == 1 {
		// an unresolved pair of a one-market policy still names the market it was looked up in
		row.Market = labels[0]
		row.Venue = sc.runtimeMarkets.Get(labels[0]).DataVenueID()
	}
	if pd.symbol != nil {
		row.SID = pd.symbol.ID
	}
	if row.Unchecked {
		sc.complete = false
	} else {
		row.Gaps = CoverageGaps(pd.ranges, table, sc.start, sc.end)
	}
	return row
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
