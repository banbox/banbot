package opt

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/opt/report"
	"github.com/banbox/banbot/orm/ormo"
	"go.uber.org/zap"
)

// writeRunCard writes run_card.json from the collected result and the files saved in OutDir. It only reads the run;
// a failure is logged and does not fail the backtest.
func (r *BTResult) writeRunCard() {
	if err := report.WriteRunCard(r.OutDir, r.buildRunCard()); err != nil {
		r.logger().Warn("write run card fail", zap.Error(err))
	}
}

func (r *BTResult) buildRunCard() *report.RunCard {
	rdeps := r.reportRuntimeDeps()
	orders := r.historyOrders()
	conv := rdeps.baseConv(orders)
	symbols := map[string]bool{}
	identity := func(od *ormo.InOutOrder) string {
		if ins := rdeps.instrumentOf(od); ins != nil {
			return ins.Scope + ":" + ins.Symbol
		}
		return od.Symbol
	}
	trades := make([]report.RunCardTrade, 0, len(orders))
	modes := map[string]bool{}
	turnover, netFunding := 0.0, 0.0
	for _, od := range orders {
		name := identity(od)
		symbols[name] = true
		rate, ok := orderBaseRate(conv, od)
		if !ok || od.Enter == nil || od.Enter.Filled == 0 {
			continue
		}
		fee := od.Enter.FeeQuote
		turnover += od.EnterCost() * rate
		if od.Exit != nil {
			fee += od.Exit.FeeQuote
			turnover += od.Notional(od.Exit.Average, od.Exit.Filled) * rate
		}
		funding := od.GetInfoFloat64("funding")
		if funding != 0 {
			if mode := od.GetInfoString("funding_mode"); mode != "" {
				modes[mode] = true
			}
		}
		netFunding += funding * rate
		trades = append(trades, report.RunCardTrade{Symbol: name,
			Key:    fmt.Sprintf("%013d|%013d|%s|%s|%s", od.RealEnterMS(), od.RealExitMS(), name, od.Strategy, od.EnterTag),
			Profit: od.Profit * rate, Fee: fee * rate, Funding: funding * rate})
	}
	if state := r.runtimeCore(); state != nil && rdeps != nil && rdeps.Symbols != nil {
		for _, pairs := range state.StrategyTimeFramesSnapshot() {
			for sid := range pairs {
				if ins := rdeps.Symbols.BySID(sid); ins != nil {
					symbols[ins.Scope+":"+ins.Symbol] = true
				}
			}
		}
	}

	returns := make([]float64, len(r.DailyReturns))
	for i, row := range r.DailyReturns {
		returns[i] = row[1]
	}
	card := &report.RunCard{
		SchemaVersion:  report.RunCardSchemaVersion,
		Engine:         report.RunCardEngine{Version: core.Version, BtFeatureLevel: core.BtFeatureLevel},
		StrategySource: r.hashStrategySource(),
		Data:           report.RunCardData{StartMS: r.StartMS, EndMS: r.EndMS, SymbolCount: len(symbols), SymbolsHash: hashNames(symbols)},
		Determinism:    report.RunCardDeterm{Level: report.DeterminismOrdered},
		Warnings:       warningCodes(r.DistortionWarnings),
		Metrics: report.RunCardMetrics{OrderNum: r.OrderNum, TotalProfit: r.TotProfit, WinRatePct: r.WinRatePct,
			MaxDrawdownPct: r.MaxDrawDownPct, SharpeRatio: r.SharpeRatio, SortinoRatio: r.SortinoRatio,
			UlcerIndex: r.UlcerIndex, SteadyScore: r.SteadyScore, Liquidated: r.Liquidated},
		Assumptions: report.RunCardAssumption{FeeTotal: r.TotFee, IntrabarPolicy: r.IntrabarPolicy,
			Funding: report.RunCardFunding{Modes: sortedKeys(modes), NetPaid: netFunding}},
		Robustness: report.NewRunCardRobustness(report.RunCardInput{Trades: trades, DailyReturns: returns,
			AnnualDays: r.AnnualDays, TotalInvest: r.TotalInvest, Liquidated: r.Liquidated,
			FXIncomplete: len(r.FXUnavailable) > 0}),
	}
	if r.BarNum == 0 {
		card.NoData = r.noData()
	}
	if r.ReturnUnavailable == "" {
		pct := r.TotProfitPct
		card.Metrics.TotalProfitPct = &pct
	}
	if turnover > 0 {
		feeRate := r.TotFee / turnover
		card.Assumptions.FeeRate = &feeRate
	}
	if cfg := r.runtimeConfig(); cfg != nil {
		a := &card.Assumptions
		a.Leverage, a.SlippageBps, a.DelistPenaltyBps = cfg.Leverage, cfg.BTSlippageBps, cfg.BTDelistPenaltyBps
		a.OrderLatencySecs, a.BtCompat, a.Funding.Apr = cfg.BTNetCost, cfg.BTCompat, cfg.BTFundingApr
		if cfg.BTStrict {
			card.Determinism.Level = report.DeterminismStrict
		}
		// the same bytes as the config.yml of the report
		if data, err := cfg.SnapshotYAML(); err == nil {
			card.ConfigHash = hashBytes(data)
		} else {
			r.logger().Warn("hash run config fail", zap.Error(err))
		}
	}
	return card
}

// noData names the configured pairs and timeframes of a run that processed no candle.
func (r *BTResult) noData() *report.NoData {
	var pairs, frames []string
	if cfg := r.runtimeConfig(); cfg != nil {
		pairs, frames = append(pairs, cfg.Pairs...), append(frames, cfg.RunTimeframes...)
		for _, policy := range cfg.Policies {
			pairs, frames = append(pairs, policy.Pairs...), append(frames, policy.RunTimeframes...)
		}
	}
	return report.NewNoData(r.StartMS, r.EndMS, pairs, frames)
}

// hashStrategySource hashes the .go files of the strat_* source copies of dumpStrategy, ordered by path.
func (r *BTResult) hashStrategySource() report.RunCardSource {
	missing := report.RunCardSource{Reason: report.RunCardNoSourceSnapshot}
	state := r.runtimeCore()
	if state == nil || r.OutDir == "" {
		return missing
	}
	groups := map[string]bool{}
	for name := range state.StrategyTimeFramesSnapshot() {
		group, _, _ := strings.Cut(name, ":")
		groups["strat_"+group] = true
	}
	digest := sha256.New()
	files, unsaved := 0, 0
	root := os.DirFS(r.OutDir)
	for _, dir := range sortedKeys(groups) {
		found := 0
		err := fs.WalkDir(root, filepath.ToSlash(dir), func(path string, entry fs.DirEntry, err error) error {
			if err != nil || !entry.Type().IsRegular() || !strings.HasSuffix(path, ".go") {
				return err
			}
			content, err := fs.ReadFile(root, path)
			if err != nil {
				return err
			}
			_, _ = io.WriteString(digest, strconv.Quote(path)+hashBytes(content)+"\n")
			found++
			return nil
		})
		if err != nil || found == 0 {
			unsaved++
		}
		files += found
	}
	switch {
	case files == 0:
		return missing
	case unsaved > 0:
		return report.RunCardSource{Reason: report.RunCardIncompleteSourceSnapshot}
	}
	return report.RunCardSource{Hash: "sha256:" + hex.EncodeToString(digest.Sum(nil)), Files: files}
}

func hashBytes(data []byte) string {
	sum := sha256.Sum256(data)
	return "sha256:" + hex.EncodeToString(sum[:])
}

func hashNames(set map[string]bool) string {
	if len(set) == 0 {
		return ""
	}
	return hashBytes([]byte(strings.Join(sortedKeys(set), "\n")))
}

func sortedKeys(set map[string]bool) []string {
	keys := make([]string, 0, len(set))
	for key := range set {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}

func warningCodes(warnings []DistortionWarning) []string {
	codes := map[string]bool{}
	for _, w := range warnings {
		codes[w.Code] = true
	}
	return sortedKeys(codes)
}
