package research

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
)

func renderHoldoutEvidence(b *strings.Builder, result CheckResult, main TrialMetrics) {
	m, a, e := result.Metrics, result.Audit, result.experiment
	fmt.Fprintf(b, "# 回测试验证据\n\n训练 UTC `[%s, %s)`，冻结训练组 `%s`，主矩阵 %d 次。见 [矩阵](matrix.json) 和 [逐试验审计](audit.json)。\n",
		e.TrainStart, e.TrainEnd, e.FrozenTrial, len(m.Trials))
	fmt.Fprintf(b, "主留出 UTC `[%s, %s)`。\n\n", reportDate(main.Start), reportDate(main.End))
	b.WriteString("| 试验 | 滑点 bps | Steady | 夏普 | 收益 | 最大回撤 | 交易数 | 压力订单路径 | 审计旗标 |\n")
	b.WriteString("|---|---:|---:|---:|---:|---:|---:|---|---|\n")
	printRow := func(t TrialMetrics, bps, path string) {
		flags := make([]string, 0, len(a.Trials[t.ID].Flags))
		for _, f := range a.Trials[t.ID].Flags {
			flags = append(flags, "`"+f+"`")
		}
		fmt.Fprintf(b, "| `%s` | %s | %s | %s | %.3f%% | %.3f%% | %d | %s | %s |\n",
			t.ID, bps, printMetric(t.Steady), printSharpe(t.Sharpe), t.Return, t.Drawdown, t.Orders, path, reportList(flags))
	}
	printRow(main, "—", "—")
	for _, stress := range a.Slippage {
		for _, t := range m.Trials {
			if t.ID == stress.Stress {
				path := "一致"
				if !stress.MatchedPaths {
					path = "变化，见入场对照"
				}
				printRow(t, fmt.Sprintf("%g → %g", stress.BPS[0], stress.BPS[1]), path)
				break
			}
		}
	}
	attr := a.Trials[main.ID]
	fmt.Fprintf(b, "\n最大盈利单占盈利单总额 %s，占正已平仓净额 %s。扣除该笔后的已平仓净额 %.3f。\n",
		reportShare(attr.GrossWinnerShare), reportShare(attr.WinnerShare), attr.NetWithoutWinner)
	b.WriteString("\n## 截短前缀\n\n| 截短试验 | 门禁 | 信号 | 模拟成交 | 订单 | 日权益点 | 旗标 |\n")
	b.WriteString("|---|---|---:|---:|---:|---:|---|\n")
	for _, p := range a.Prefixes {
		fmt.Fprintf(b, "| `%s` | %s | %d | %d | %d/%d | %d | %s |\n",
			p.Short, p.Status, p.Signals, p.Fills, p.Orders[0], p.Orders[1], p.Marks, reportList(p.Warnings))
	}
	if x := a.Execution; x != nil {
		var frequencies []string
		for _, tf := range slices.Sorted(maps.Keys(x.PhysicalTimeframes)) {
			frequencies = append(frequencies, fmt.Sprintf("%s %d", tf, x.PhysicalTimeframes[tf]))
		}
		fmt.Fprintf(b, "\n## 主留出成交时序\n\n引擎成交 %d 次（期末强平 %d），物理 K 线 %s。滑点调整后价域外 %d，窗外 %d，无覆盖 %d，仅同级或更粗 K 线 %d，入场缺信号 %d，早于信号 %d。\n",
			x.Fills, x.Terminal, reportList(frequencies), x.OutsideRange, x.OutsideWindow, x.MissingBar, x.Coarse, x.WithoutSignal, x.BeforeSignal)
		b.WriteString("K 线只验证价域，盘中顺序和逐笔价格仍是模拟。见 [逐笔证据](execution-evidence.json)。\n")
	}
	months, trades := result.protocol.HoldoutMonths, result.protocol.Rating.MinTrades
	var values []float64
	adequate := 0
	for _, row := range m.Revalidation {
		if row.Steady != nil {
			values = append(values, *row.Steady)
			if row.Orders >= trades && hasMonths(row.Start, row.End, months) {
				adequate++
			}
		}
	}
	var median, worst *float64
	if n := len(values); n > 0 {
		slices.Sort(values)
		center := (values[(n-1)/2] + values[n/2]) / 2
		median, worst = &center, &values[0]
	}
	fmt.Fprintf(b, "\n## 冻结复验\n\nSteady 有定义 %d 窗，达到 %d 个月且至少 %d 笔 %d 窗。Steady 中位数 %s，最差 %s。\n",
		len(values), months, trades, adequate, printMetric(median), printMetric(worst))
	if len(m.Revalidation) > 0 {
		b.WriteString("\n| 窗口 | 品种 | 区间 UTC | Steady | 夏普 | 交易数 |\n|---|---|---|---:|---:|---:|\n")
	}
	for _, row := range m.Revalidation {
		fmt.Fprintf(b, "| [%s](revalidation/trials/%s.json) | %s | `[%s, %s)` | %s | %s | %d |\n",
			row.ID, row.ID, strings.Join(row.Pairs, ", "), reportDate(row.Start), reportDate(row.End), printMetric(row.Steady), printSharpe(row.Sharpe), row.Orders)
	}
}

func reportShare(share *float64) string {
	if share == nil {
		return "—"
	}
	return fmt.Sprintf("%.3f%%", *share*100)
}

func reportList(values []string) string {
	if len(values) == 0 {
		return "—"
	}
	return strings.Join(values, ", ")
}

func reportDate(ms int64) string {
	return time.UnixMilli(ms).UTC().Format("2006-01-02T15:04:05+00:00")
}
