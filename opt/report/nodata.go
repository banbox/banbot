package report

import (
	"fmt"
	"slices"
	"strings"
	"time"
)

// NoData says a finished run processed no candle: its metrics (0% return, 0 Sharpe) describe nothing. It is nil for
// a run with data, so every consumer tests for presence (JSON `no_data` absent or false).
type NoData struct {
	BarsProcessed int      `json:"bars_processed"`
	StartMS       int64    `json:"start_ms"`
	EndMS         int64    `json:"end_ms"`
	Pairs         []string `json:"pairs"`      // configured pairs, none of which had data; empty when the list is dynamic
	Timeframes    []string `json:"timeframes"` // configured timeframes, none of which had data
	Message       string   `json:"message"`
	MessageZh     string   `json:"messageZh"`
	Next          string   `json:"next"`
}

// NewNoData describes a run over [startMS, endMS) that processed nothing.
func NewNoData(startMS, endMS int64, pairs, timeframes []string) *NoData {
	pairs, timeframes = uniq(pairs), uniq(timeframes)
	span := fmt.Sprintf("%s to %s", day(startMS), day(endMS))
	who, whoZh := strings.Join(pairs, ", "), strings.Join(pairs, "、")
	if who == "" {
		who, whoZh = "the dynamic pair list", "动态交易对列表"
	}
	frames := strings.Join(timeframes, ", ")
	return &NoData{StartMS: startMS, EndMS: endMS, Pairs: pairs, Timeframes: timeframes,
		Message:   fmt.Sprintf("No candles were processed for %s (%s) from %s, so there is no result: the return and ratios are not findings.", who, frames, span),
		MessageZh: fmt.Sprintf("%s（%s）在 %s 至 %s 没有处理任何 K 线，因此没有结果：收益率与各项比率不代表任何结论。", whoZh, frames, day(startMS), day(endMS)),
		Next: fmt.Sprintf("Download candles for %s (%s) covering %s: MCP tool submit_data_download, or CLI `banbot kline down`; or choose a period the data exists for. Then run again (rerun_backtest). Do not report this run's 0%% return as a result.",
			who, frames, span)}
}

func day(ms int64) string { return time.UnixMilli(ms).UTC().Format("2006-01-02") }

func uniq(values []string) []string {
	out := []string{}
	for _, value := range values {
		if value = strings.TrimSpace(value); value != "" && !slices.Contains(out, value) {
			out = append(out, value)
		}
	}
	return out
}
