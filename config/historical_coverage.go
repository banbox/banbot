package config

import (
	"fmt"
	"slices"
)

type HistoricalCoverageRange struct {
	StartMS int64 `yaml:"start_ms" mapstructure:"start_ms" doc:"Range start in Unix ms (inclusive, not negative)." doc_zh:"区间起点毫秒时间戳（含，非负）"`
	StopMS  int64 `yaml:"stop_ms" mapstructure:"stop_ms" doc:"Range end in Unix ms (exclusive); must be after start_ms and not after baseline_end_ms." doc_zh:"区间终点毫秒时间戳（不含）；须晚于 start_ms 且不晚于 baseline_end_ms"`
}

type HistoricalCoverageConfig struct {
	BaselineEndMS         int64                                           `yaml:"baseline_end_ms" mapstructure:"baseline_end_ms" doc:"Unix ms end of the archived history baseline (exclusive); must be after the backtest start and not after its end. Bars at or after it are allowed for symbols/timeframes listed in bars." doc_zh:"历史基线结束的毫秒时间戳（不含）；须晚于回测起点且不晚于终点。bars 中已列出的品种/周期在此之后的 bar 视为允许"`
	HistoricalResultEndMS int64                                           `yaml:"historical_result_end_ms,omitempty" mapstructure:"historical_result_end_ms" doc:"Optional Unix ms end of the historical result; 0 = unset, otherwise between baseline_end_ms and the backtest end." doc_zh:"可选的历史结果结束毫秒时间戳，0=未设置，否则须在 baseline_end_ms 与回测终点之间"`
	Bars                  map[string]map[string][]HistoricalCoverageRange `yaml:"bars" mapstructure:"bars" doc:"Authorized logical bars as symbol -> timeframe -> [start_ms, stop_ms) ranges; required, overlapping ranges are merged and must end by baseline_end_ms." doc_zh:"已授权的逻辑 K 线区间：品种 -> 周期 -> [start_ms, stop_ms)；必填，重叠区间会合并且须不晚于 baseline_end_ms"`
	PhysicalBars          map[string]map[string][]HistoricalCoverageRange `yaml:"physical_bars,omitempty" mapstructure:"physical_bars" doc:"Evidence of the physical bars stored, same shape as bars; validated and carried per symbol, not used by the bar allow check." doc_zh:"实际物理表 K 线的证据，结构同 bars；仅校验并按品种携带，不参与 K 线放行判断"`
	ListingPrefixes       map[string]map[string][]HistoricalCoverageRange `yaml:"listing_prefixes" mapstructure:"listing_prefixes" doc:"Evidence of the listing prefix of new symbols, same shape as bars; validated and carried per symbol, not used by the bar allow check." doc_zh:"新上市品种的上市前缀证据，结构同 bars；仅校验并按品种携带，不参与 K 线放行判断"`
}

func (c *HistoricalCoverageConfig) Normalize(runRange *TimeTuple) error {
	if runRange == nil || c.BaselineEndMS <= runRange.StartMS || c.BaselineEndMS > runRange.EndMS {
		return fmt.Errorf("historical_coverage baseline_end_ms must be after the start and at or before the end of the backtest range")
	}
	if c.HistoricalResultEndMS != 0 &&
		(c.HistoricalResultEndMS < c.BaselineEndMS || c.HistoricalResultEndMS > runRange.EndMS) {
		return fmt.Errorf("historical_coverage historical_result_end_ms must be at or after baseline_end_ms and at or before the backtest end")
	}
	if len(c.Bars) == 0 {
		return fmt.Errorf("historical_coverage bars are required")
	}
	if err := normalizeHistoricalCoverageRanges(c.Bars, c.BaselineEndMS); err != nil {
		return err
	}
	if err := normalizeHistoricalCoverageRanges(c.PhysicalBars, c.BaselineEndMS); err != nil {
		return err
	}
	return normalizeHistoricalCoverageRanges(c.ListingPrefixes, c.BaselineEndMS)
}

func normalizeHistoricalCoverageRanges(bars map[string]map[string][]HistoricalCoverageRange,
	baselineEndMS int64,
) error {
	for symbol, timeframes := range bars {
		if symbol == "" || len(timeframes) == 0 {
			return fmt.Errorf("historical_coverage contains an empty symbol or timeframe set")
		}
		for timeframe, ranges := range timeframes {
			if timeframe == "" || len(ranges) == 0 {
				return fmt.Errorf("historical_coverage contains an empty timeframe or range set")
			}
			for _, item := range ranges {
				if item.StartMS < 0 || item.StopMS <= item.StartMS || item.StopMS > baselineEndMS {
					return fmt.Errorf("historical_coverage has an invalid range for %s %s", symbol, timeframe)
				}
			}
			merged := MergeCoverageRanges(ranges)
			timeframes[timeframe] = merged
		}
	}
	return nil
}

// MergeCoverageRanges sorts ranges by start and merges those that overlap or touch, in place (the result shares
// ranges' storage).
func MergeCoverageRanges(ranges []HistoricalCoverageRange) []HistoricalCoverageRange {
	slices.SortFunc(ranges, func(a, b HistoricalCoverageRange) int {
		if a.StartMS < b.StartMS {
			return -1
		}
		if a.StartMS > b.StartMS {
			return 1
		}
		return 0
	})
	merged := ranges[:0]
	for _, item := range ranges {
		if len(merged) == 0 || item.StartMS > merged[len(merged)-1].StopMS {
			merged = append(merged, item)
			continue
		}
		merged[len(merged)-1].StopMS = max(merged[len(merged)-1].StopMS, item.StopMS)
	}
	return merged
}

// ForSymbol projects the coverage onto one symbol: the baseline and result bounds plus that symbol's logical,
// physical and listing-prefix ranges (a nil receiver yields nil).
func (c *HistoricalCoverageConfig) ForSymbol(symbol string) *HistoricalCoverageConfig {
	if c == nil {
		return nil
	}
	result := &HistoricalCoverageConfig{
		BaselineEndMS:         c.BaselineEndMS,
		HistoricalResultEndMS: c.HistoricalResultEndMS,
	}
	if timeframes := c.Bars[symbol]; len(timeframes) > 0 {
		result.Bars = map[string]map[string][]HistoricalCoverageRange{symbol: timeframes}
	}
	if c.PhysicalBars != nil {
		result.PhysicalBars = map[string]map[string][]HistoricalCoverageRange{symbol: c.PhysicalBars[symbol]}
	}
	if c.ListingPrefixes != nil {
		result.ListingPrefixes = map[string]map[string][]HistoricalCoverageRange{symbol: c.ListingPrefixes[symbol]}
	}
	return result
}

func (c *HistoricalCoverageConfig) Clone() *HistoricalCoverageConfig {
	if c == nil {
		return nil
	}
	return cloneConfigValue(c).(*HistoricalCoverageConfig)
}

func (c *HistoricalCoverageConfig) Allows(timeframe string, timeMS int64) bool {
	return c.AllowsWithEnd(timeframe, timeMS, 0)
}

func (c *HistoricalCoverageConfig) AllowsWithEnd(timeframe string, timeMS, endMS int64) bool {
	if c == nil {
		return true
	}
	if endMS > 0 && timeMS >= endMS {
		return false
	}
	for _, timeframes := range c.Bars {
		ranges, exists := timeframes[timeframe]
		if !exists {
			continue
		}
		// The archived bar plan is also the allow-list for the extension tail.
		// A newly requested symbol/timeframe must never gain access merely because
		// its timestamp is after the historical baseline.
		if timeMS >= c.BaselineEndMS {
			return true
		}
		index, found := slices.BinarySearchFunc(ranges, timeMS, func(item HistoricalCoverageRange, target int64) int {
			if item.StopMS <= target {
				return -1
			}
			if item.StartMS > target {
				return 1
			}
			return 0
		})
		if found && index < len(ranges) {
			return true
		}
	}
	return false
}
