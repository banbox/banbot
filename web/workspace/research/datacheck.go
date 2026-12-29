package research

import (
	"slices"

	"github.com/banbox/banbot/config"
)

// Codes of DataCheck.Code: how far the preflight looked at the stored candles.
const (
	DataCoverageComplete   = "data_coverage_complete"
	DataCoverageGaps       = "data_coverage_gaps"
	DataCoveragePartial    = "data_coverage_partial"
	DataCoverageNotChecked = "data_coverage_not_checked"
)

// DataCheck states what a passed preflight did and did not check. The configuration was validated; data coverage is
// reported and never enforced by the preflight.
type DataCheck struct {
	Code      string `json:"code"`
	Enforced  bool   `json:"enforced"`
	Message   string `json:"message"`
	MessageZh string `json:"messageZh"`
	Next      string `json:"next,omitempty"`
}

// NewDataCheck builds the statement from the coverage rows of a configuration; checked reports that the scan covered
// every configured pair and timeframe.
func NewDataCheck(cfg *config.Config, rows []Coverage, checked bool) *DataCheck {
	gaps := slices.ContainsFunc(rows, func(row Coverage) bool { return len(row.Gaps) > 0 })
	noDownload := cfg != nil && cfg.BTNoKlineDownload
	out := &DataCheck{}
	switch {
	case len(rows) == 0:
		out.Code = DataCoverageNotChecked
		out.Message = "Configuration checks passed. Data coverage was not checked."
		out.MessageZh = "配置检查通过。未检查数据覆盖情况。"
	case gaps:
		out.Code = DataCoverageGaps
		out.Message = "Configuration checks passed. Stored candles were checked and have gaps; this is not enforced, so the backtest can still be submitted."
		out.MessageZh = "配置检查通过。已检查存储的 K 线，存在缺口；此项不强制，仍可提交回测。"
		if noDownload {
			out.Next = "Candle downloads are off (bt_no_kline_download), so the run only reads stored candles: download the gaps in data_coverage first (submit_data_download), then submit."
			out.MessageZh += "已关闭 K 线下载（bt_no_kline_download），回测只读取已存储的 K 线：请先下载缺口数据。"
			out.Message += " Candle downloads are off (bt_no_kline_download): download the missing candles first."
		} else {
			out.Next = "Submit: the run downloads them itself where the data venue publishes public candles."
			out.Message += " The run downloads missing public candles itself."
			out.MessageZh += "回测会自行下载缺失的公开 K 线。"
		}
	case checked:
		out.Code = DataCoverageComplete
		out.Message = "Configuration checks passed. Stored candles cover the window for the listed pairs and timeframes; warm-up bars and supplemental series are not part of this check."
		out.MessageZh = "配置检查通过。存储的 K 线覆盖了所列交易对与周期的回测区间；预热数据与附加序列不在此检查范围内。"
	default:
		out.Code = DataCoveragePartial
		out.Message = "Configuration checks passed. Data coverage was only partly checked (for example a dynamic or wildcard pair list or an unresolved symbol), and it is not enforced."
		out.MessageZh = "配置检查通过。数据覆盖仅部分检查（例如动态或通配交易对、无法解析的品种），且不强制。"
	}
	if !gaps && cfg != nil && cfg.BTStrict && cfg.HistoricalCoverage != nil {
		out.Message += " The strict replay checks historical_coverage when it runs."
		out.MessageZh += "严格回放会在运行时校验 historical_coverage。"
	}
	return out
}
