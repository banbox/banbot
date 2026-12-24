package opt

import (
	"strings"

	"github.com/banbox/banbot/opt/report"
)

const (
	reportLangEn = "en-US"
	reportLangZh = "zh-CN"
)

// reportLang is the language of the chart pages: ReportLang, else the runtime's show_lang_code; Chinese for a zh
// code, English otherwise (including when none is set).
func (r *BTResult) reportLang() string {
	lang := r.ReportLang
	if cfg := r.runtimeConfig(); lang == "" && cfg != nil {
		lang = cfg.ShowLangCode
	}
	if strings.HasPrefix(strings.ToLower(strings.TrimSpace(lang)), "zh") {
		return reportLangZh
	}
	return reportLangEn
}

func (r *BTResult) tagNames() map[string]string {
	if r.TagNames != nil {
		return r.TagNames
	}
	if cfg := r.runtimeConfig(); cfg != nil {
		return cfg.ReportTagNames
	}
	return nil
}

// tagLabelNames names the "strategy:tag" series that names covers: by the whole label, else by the tag after the
// strategy, keeping the strategy.
func tagLabelNames(items []*report.ChartDs, names map[string]string) map[string]string {
	out := map[string]string{}
	for _, item := range items {
		if name := names[item.Label]; name != "" {
			out[item.Label] = name
			continue
		}
		// a strategy name may hold a colon itself (name:policy), the tag is what follows the last one
		if i := strings.LastIndexByte(item.Label, ':'); i >= 0 && names[item.Label[i+1:]] != "" {
			out[item.Label] = item.Label[:i+1] + names[item.Label[i+1:]]
		}
	}
	return out
}

type reportTexts struct {
	assetsTitle, entersTitle string
	assets, enters           report.ChartTexts
	// series names the datasets of the assets page
	series map[string]string
}

func chartTextsOf(lang string) *reportTexts {
	if lang == reportLangZh {
		return &reportTexts{
			assetsTitle: "实时资产/可用余额/浮动盈亏/提现/持仓订单数",
			entersTitle: "各策略入场标签累计利润",
			assets:      report.ChartTexts{ToggleAll: "全部显示/隐藏", XAxis: "时间", YAxis: "金额", YRight: "订单数/任务数"},
			enters:      report.ChartTexts{ToggleAll: "全部显示/隐藏", XAxis: "时间", YAxis: "累计利润"},
			series: map[string]string{"Real": "总资产", "Available": "可用余额", "Profit": "已实现利润", "UnPOL": "浮动盈亏",
				"Withdraw": "提现", "OrderNum": "持仓订单数", "JobNum": "任务数"},
		}
	}
	return &reportTexts{
		assetsTitle: "Real-time Assets/Balances/Unrealized P&L/Withdrawals/Concurrent Orders",
		entersTitle: "Strategy Enter Tag Cum Profits",
		assets:      report.ChartTexts{ToggleAll: "Toggle All", XAxis: "Time", YAxis: "Amount", YRight: "Orders / jobs"},
		enters:      report.ChartTexts{ToggleAll: "Toggle All", XAxis: "Time", YAxis: "Cumulative profit"},
		series: map[string]string{"Real": "Total assets", "Available": "Available", "Profit": "Realized profit",
			"UnPOL": "Unrealized P&L", "Withdraw": "Withdrawn", "OrderNum": "Open orders", "JobNum": "Jobs"},
	}
}
