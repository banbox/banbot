package opt

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/opt/report"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/pkg/fsx"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
	"go.uber.org/zap"
)

// printBtResult prints the report and writes the result files. The returned error is the one that matters for the
// caller's exit status: detail.json is the machine-readable result, so failing to write it fails the run.
func (r *BTResult) printBtResult(reset bool) *errs.Error {
	if cfg := r.runtimeConfig(); cfg != nil && cfg.StratPerf != nil && cfg.StratPerf.Enable {
		if state := r.runtimeCore(); state != nil {
			state.DumpPerfs(r.OutDir)
		}
	}
	orders := r.historyOrders()
	r.logger().Info("BackTest Reports:\n" + r.cmdReports(orders))
	if short := r.FundShortage; short != nil {
		r.logger().Warn("insufficient wallet balance during backtest, see `fundShortage` in detail.json",
			zap.Int("entryRejects", short.EntryRejects), zap.Int("entryReduced", short.EntryReduced))
	}
	if r.OrderNum > 0 && r.HitSlTp >= DistCoarseMinCount && float64(r.HitSlTp)/float64(r.OrderNum) >= DistCoarseMinRatio {
		r.logger().Warn("Stop-loss & take-profit both reachable in one K-line for many orders — recheck with `run_policy[i].refine_tf`",
			zap.Int("bad", r.HitSlTp), zap.Int("total", r.OrderNum))
	}
	r.logDistortions()
	r.logger().Info("Saved", zap.String("at", r.OutDir))
	r.logger().Info("To view reports and charts in the browser: bot web --datadir <your data directory>, then Backtest")
	// Intermediate snapshots exclude open-position margin from available cash.
	// Reconcile the final balance only after the backtest has closed positions.
	if reset && r.CalcDiff > 0.01 {
		r.logger().Error("TotInvestment + TotProfit != FinalBalance, may be bug, please report on github",
			zap.Float64("total_invest", r.TotalInvest), zap.Float64("total_profit", r.TotProfit),
			zap.Float64("final_balance", r.FinBalance), zap.Float64("final_withdraw", r.FinWithdraw),
			zap.Float64("calc_diff", r.CalcDiff))
	}
	return r.dumpBtFiles(reset)
}

func (r *BTResult) cmdReports(orders []*ormo.InOutOrder) string {
	if len(orders) == 0 {
		return report.Compose(nil, "No Orders Found\n"+r.textMetrics(orders))
	}
	return report.Compose([]report.Section{
		{Title: " Pair Profits ", Text: textGroupPairs(r)},
		{Title: " Date Profits ", Text: textGroupDays(r)},
		{Title: " Profit Ranges ", Text: textGroupProfitRanges(r)},
		{Title: " Enter Tag ", Text: textGroupEntTags(r)},
		{Title: " Exit Tag ", Text: textGroupExitTags(r)},
		{Title: " Drawdowns Top 10 ", Text: textDrawdowns(r)},
	}, r.textMetrics(orders))
}

// dumpBtFiles writes the result files of a run. detail.json, orders.csv, orders.gob and config.yml are inputs of
// `opt/repro` (compare, verify) and of `tool bt-result` / `tool sim-bt`, so a failure to write any of them fails the
// run; every file is still attempted (a partial result directory is easier to diagnose than a missing one). The
// charts, the strategy output logs and the strategy source backup are conveniences: their failure is only logged.
func (r *BTResult) dumpBtFiles(reset bool) *errs.Error {
	orders := r.historyOrders()
	var failed []error
	if err := dumpOrdersCSV(orders, filepath.Join(r.OutDir, "orders.csv"), r.reportRuntimeDeps()); err != nil {
		r.logger().Error("dump orders.csv fail", zap.Error(err))
		failed = append(failed, fmt.Errorf("orders.csv: %w", err))
	}
	if err := ormo.DumpOrdersGobItems(filepath.Join(r.OutDir, "orders.gob"), orders); err != nil {
		r.logger().Error("dump orders.gob fail", zap.Error(err))
		failed = append(failed, fmt.Errorf("orders.gob: %w", err))
	}
	if err := r.dumpConfig(); err != nil {
		failed = append(failed, fmt.Errorf("config.yml: %w", err))
	}

	if reset {
		r.dumpStrategy()
	}

	r.dumpStratOutputs(reset)

	r.DumpCharts()

	detailErr := r.dumpDetail("")
	if detailErr != nil {
		return detailErr
	}
	if len(failed) > 0 {
		return errs.New(errs.CodeIOWriteFail, fmt.Errorf("result files not written: %w", errors.Join(failed...)))
	}
	return nil
}

// DumpOrdersCSV uses the run's timezone and configuration, so
// reports from sibling runtimes do not borrow process-global settings.
func DumpOrdersCSV(orders []*ormo.InOutOrder, outPath string, deps *biz.RuntimeDeps) error {
	return dumpOrdersCSV(orders, outPath, NewReportDeps(deps))
}

func (r *BTResult) dumpConfig() error {
	cfg := r.runtimeConfig()
	if cfg == nil {
		r.logger().Error("runtime config is unavailable while dumping backtest config")
		return errors.New("runtime config is unavailable")
	}
	data, err := cfg.SnapshotYAML()
	if err != nil {
		r.logger().Error("marshal config as yaml fail", zap.Error(err))
		return err
	}
	outName := filepath.Join(r.OutDir, "config.yml")
	// 这里不检查是否存在，直接覆盖，因webUI创建的带有敏感信息
	if err := os.WriteFile(outName, data, 0644); err != nil {
		r.logger().Error("save yaml to file fail", zap.Error(err))
		return err
	}
	return nil
}

func (r *BTResult) dumpStrategy() {
	stratDir := r.strategyDir()
	if stratDir == "" {
		r.logger().Info("env `BanStratDir` not configured, skip backup strategy")
		return
	}
	pairTfs := map[string]map[int32]string(nil)
	if state := r.runtimeCore(); state != nil {
		pairTfs = state.StrategyTimeFramesSnapshot()
	}
	for name := range pairTfs {
		dname := strings.Split(name, ":")[0]
		curDir, err_ := fsx.FindSubPath(stratDir, dname, 3)
		if err_ != nil {
			r.logger().Warn("skip backup strat", zap.String("name", name), zap.Error(err_))
			continue
		}
		tgtDir := fmt.Sprintf("%s/strat_%s", r.OutDir, dname)
		err_ = fsx.CopyDirExcluding(curDir, tgtDir, r.OutDir)
		if err_ != nil {
			r.logger().Warn("backup strat fail", zap.String("name", name), zap.Error(err_))
		}
	}
}

func (r *BTResult) dumpStratOutputs(reset bool) {
	groups := make(map[string][]string)
	pairStrats := map[int32]map[string]*strat.TradeStrat(nil)
	if state := r.strategyState(); state != nil {
		pairStrats = state.PairStrategiesView()
	}
	for _, items := range pairStrats {
		for _, stgy := range items {
			rows := stgy.SnapshotOutputs(reset)
			if len(rows) == 0 {
				continue
			}
			groups[stgy.Name] = append(groups[stgy.Name], rows...)
		}
	}
	for name, rows := range groups {
		name = strings.ReplaceAll(name, ":", "_")
		outPath := fmt.Sprintf("%s/%s.log", r.OutDir, name)
		file, err := os.Create(outPath)
		if err != nil {
			r.logger().Error("create strategy output file fail", zap.String("name", name), zap.Error(err))
			continue
		}
		_, err = file.WriteString(strings.Join(rows, "\n"))
		if err != nil {
			r.logger().Error("write strategy output fail", zap.String("name", name), zap.Error(err))
		}
		err = file.Close()
		if err != nil {
			r.logger().Error("close strategy output fail", zap.String("name", name), zap.Error(err))
		}
	}
}

func (r *BTResult) DumpCharts() {
	odNum := make([]float64, 0, len(r.Plots.OdNum))
	for _, v := range r.Plots.OdNum {
		odNum = append(odNum, float64(v))
	}
	jobNum := make([]float64, 0, len(r.Plots.JobNum))
	for _, v := range r.Plots.JobNum {
		jobNum = append(jobNum, float64(v))
	}
	outPath := fmt.Sprintf("%s/assets.html", r.OutDir)
	lang := r.reportLang()
	text := chartTextsOf(lang)
	tplPath := filepath.Join(r.dataDir(), "lines.html")
	tplData, _ := os.ReadFile(tplPath)
	dataList := []*report.ChartDs{
		{Label: "Real", Data: r.Plots.Real},
		{Label: "Available", Data: r.Plots.Available},
		{Label: "Profit", Data: r.Plots.Profit, Hidden: true},
		{Label: "UnPOL", Data: r.Plots.UnrealizedPOL, Hidden: true},
		{Label: "Withdraw", Data: r.Plots.WithDraw, Hidden: true},
		{Label: "OrderNum", Data: odNum, YAxisID: "yRight", Hidden: true},
		{Label: "JobNum", Data: jobNum, YAxisID: "yRight", Hidden: true},
	}
	if len(r.Plots.More) > 0 {
		dataList = append(dataList, r.Plots.More...)
	}
	page := &report.Chart{TplData: tplData, Title: text.assetsTitle, Labels: r.Plots.Labels, Precision: 5, Datasets: dataList,
		Banner: distortionBanner(r.DistortionWarnings, lang), Texts: &text.assets, LabelNames: text.series}
	err := page.DumpFile(outPath)
	if err != nil {
		r.logger().Error("save assets.html fail", zap.Error(err))
	} else if cerr := report.WriteCard(r.OutDir, report.NewCard(dataList[0].Data, dataList[1].Data)); cerr != nil {
		r.logger().Warn("save card.json fail", zap.Error(cerr))
	}
	// Draw cumulative profit curves for each entry tag separately
	// 为入场标签分别绘制累计利润曲线
	if len(r.EntLabels) > 0 {
		outPath = fmt.Sprintf("%s/enters.html", r.OutDir)
		page = &report.Chart{Title: text.entersTitle, Labels: r.EntLabels, Precision: 5, Datasets: r.EntDatasets,
			Texts: &text.enters, LabelNames: tagLabelNames(r.EntDatasets, r.tagNames())}
		err = page.DumpFile(outPath)
		if err != nil {
			r.logger().Error("Dump EnterTag CumProfits fail", zap.Error(err))
		}
	}
}

// dumpDetail writes detail.json (outPath "" = OutDir/detail.json). The file is written whole or not at all (temp file +
// rename); a failure is logged and returned, never swallowed: a run without its detail.json has no result.
func (r *BTResult) dumpDetail(outPath string) *errs.Error {
	if outPath == "" {
		outPath = fmt.Sprintf("%s/detail.json", r.OutDir)
	}
	if r.CreateMS == 0 {
		r.CreateMS = btime.UTCStamp()
	}
	r.SchemaVersion = DetailSchemaVersion
	r.normalizeDetailShape()
	if err := report.WriteDetail(outPath, r); err != nil {
		if err.Code == errs.CodeMarshalFail {
			r.logger().Error("marshal backtest detail fail", zap.Error(err))
		} else {
			r.logger().Error("write backtest detail fail", zap.String("path", outPath), zap.Error(err))
		}
		return err
	}
	return nil
}

// dumpOrdersCSV writes orders.csv with the dates formatted in the run's timezone.
func dumpOrdersCSV(orders []*ormo.InOutOrder, outPath string, deps *ReportDeps) error {
	return report.WriteOrdersCSV(orders, outPath, func(ms int64) string { return deps.dateStr(ms, "") })
}
