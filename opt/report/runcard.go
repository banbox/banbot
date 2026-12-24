package report

import (
	"cmp"
	"math"
	"path/filepath"
	"slices"

	"github.com/banbox/banbot/pkg/stats"
)

// RunCardFile is the run card a backtest writes next to detail.json.
const RunCardFile = "run_card.json"

// RunCardSchemaVersion is the schema_version of run_card.json.
const RunCardSchemaVersion = 1

// Parameters of the Sharpe interval.
const (
	RunCardSharpeMinDays   = 60
	RunCardSharpeResamples = 1000
	RunCardSharpeSeed      = 42
	RunCardSharpeLevel     = 0.9
)

// Reasons a robustness figure is omitted.
const (
	RunCardTooFewObservations      = "too_few_observations"
	RunCardZeroVariance            = "zero_variance"
	RunCardNoAnnualDays            = "no_annual_days"
	RunCardLiquidated              = "liquidated"
	RunCardFXIncomplete            = "fx_incomplete"
	RunCardNoOrders                = "no_orders"
	RunCardTooFewSymbols           = "too_few_symbols"
	RunCardTooFewTrades            = "too_few_trades"
	RunCardNoProfitableContributor = "no_profitable_contributor"
)

// Reasons the strategy source hash is omitted.
const (
	RunCardNoSourceSnapshot         = "no_source_snapshot"
	RunCardIncompleteSourceSnapshot = "incomplete_source_snapshot"
)

// Determinism levels of RunCard.Determinism.
const (
	// DeterminismOrdered: symbols, orders and accounts are processed in a fixed order.
	DeterminismOrdered = "ordered"
	// DeterminismStrict: ordered, and bt_strict enforced the replay coverage.
	DeterminismStrict = "strict"
)

// RunCard says what a backtest ran with, what it assumed and how much its result depends on a few inputs. It holds
// no clock time, path or duration, so two runs of the same inputs write the same bytes.
type RunCard struct {
	SchemaVersion  int               `json:"schema_version"`
	Engine         RunCardEngine     `json:"engine"`
	StrategySource RunCardSource     `json:"strategy_source"`
	ConfigHash     string            `json:"config_hash,omitempty"`
	Data           RunCardData       `json:"data"`
	Assumptions    RunCardAssumption `json:"assumptions"`
	Determinism    RunCardDeterm     `json:"determinism"`
	// Warnings are the codes of the report's distortion warnings, sorted and without repeats.
	Warnings   []string          `json:"warnings"`
	Metrics    RunCardMetrics    `json:"metrics"`
	Robustness RunCardRobustness `json:"robustness"`
	// NoData is set only when the run processed no candle: the metrics above are not a result.
	NoData *NoData `json:"no_data,omitempty"`
}

type RunCardEngine struct {
	Version        string `json:"version"`
	BtFeatureLevel int    `json:"bt_feature_level"`
}

// RunCardSource hashes the .go files of the strategy source snapshot saved with the report.
type RunCardSource struct {
	Hash   string `json:"hash,omitempty"`
	Files  int    `json:"files,omitempty"`
	Reason string `json:"reason,omitempty"`
}

// RunCardData identifies the run window and the symbols; the bar values themselves are not hashed.
type RunCardData struct {
	StartMS     int64  `json:"start_ms"`
	EndMS       int64  `json:"end_ms"`
	SymbolCount int    `json:"symbol_count"`
	SymbolsHash string `json:"symbols_hash,omitempty"`
}

type RunCardAssumption struct {
	Leverage float64 `json:"leverage"`
	// FeeTotal is the fees booked by the ledger in the base currency; FeeRate is FeeTotal over the traded notional
	// (entries and exits), absent without fills.
	FeeTotal         float64        `json:"fee_total"`
	FeeRate          *float64       `json:"fee_rate,omitempty"`
	SlippageBps      float64        `json:"slippage_bps"`
	DelistPenaltyBps float64        `json:"delist_penalty_bps"`
	OrderLatencySecs float64        `json:"order_latency_secs"`
	Funding          RunCardFunding `json:"funding"`
	IntrabarPolicy   string         `json:"intrabar_policy,omitempty"`
	BtCompat         string         `json:"bt_compat,omitempty"`
}

type RunCardFunding struct {
	// Modes are how funding was booked on the orders that paid or received it: real (stored settlements), approx
	// (bt_funding_apr). Empty when no order booked funding.
	Modes []string `json:"modes"`
	Apr   float64  `json:"apr"`
	// NetPaid is in the base currency, positive = paid.
	NetPaid float64 `json:"net_paid"`
}

type RunCardDeterm struct {
	Level string `json:"level"`
	// DataPinned is false: stored bars may be updated or downloaded between runs.
	DataPinned bool `json:"data_pinned"`
}

// RunCardMetrics repeats the headline figures of detail.json.
type RunCardMetrics struct {
	OrderNum       int      `json:"order_num"`
	TotalProfit    float64  `json:"total_profit"`
	TotalProfitPct *float64 `json:"total_profit_pct"`
	WinRatePct     float64  `json:"win_rate_pct"`
	MaxDrawdownPct float64  `json:"max_drawdown_pct"`
	SharpeRatio    float64  `json:"sharpe_ratio"`
	SortinoRatio   float64  `json:"sortino_ratio"`
	UlcerIndex     *float64 `json:"ulcer_index"`
	SteadyScore    *float64 `json:"steady_score"`
	Liquidated     bool     `json:"liquidated"`
}

type RunCardRobustness struct {
	SharpeInterval RunCardSharpe `json:"sharpe_interval"`
	// ZeroCost and WithoutTop are estimates: they subtract or add booked amounts and do not re-run the backtest.
	ZeroCost   RunCardZeroCost  `json:"zero_cost"`
	WithoutTop []RunCardWithout `json:"without_top"`
}

// RunCardSharpe is a bootstrap interval of the Sharpe ratio of the daily returns. Sharpe is the same statistic on
// the observed series and can differ from RunCardMetrics.SharpeRatio, which samples the equity curve.
type RunCardSharpe struct {
	Method     string   `json:"method"`
	Level      float64  `json:"level"`
	Samples    int      `json:"samples"`
	BlockLen   int      `json:"block_len,omitempty"`
	Resamples  int      `json:"resamples"`
	Seed       int      `json:"seed"`
	AnnualDays float64  `json:"annual_days"`
	Sharpe     *float64 `json:"sharpe,omitempty"`
	Lower      *float64 `json:"lower,omitempty"`
	Upper      *float64 `json:"upper,omitempty"`
	Reason     string   `json:"reason,omitempty"`
}

// RunCardZeroCost adds the booked fees and the net funding back to the realised profit.
type RunCardZeroCost struct {
	Estimate     bool     `json:"estimate"`
	FeesAdded    *float64 `json:"fees_added,omitempty"`
	FundingAdded *float64 `json:"funding_added,omitempty"`
	Profit       *float64 `json:"profit,omitempty"`
	ProfitPct    *float64 `json:"profit_pct,omitempty"`
	Reason       string   `json:"reason,omitempty"`
}

// Kinds of RunCardWithout.
const (
	RunCardTopSymbols = "top_symbols"
	RunCardTopTrades  = "top_trades"
)

// RunCardWithout is the realised profit less that of the K best symbols or trades (only profitable ones count, so
// Removed can be below K).
type RunCardWithout struct {
	Estimate      bool     `json:"estimate"`
	Kind          string   `json:"kind"`
	K             int      `json:"k"`
	Removed       int      `json:"removed,omitempty"`
	Symbols       []string `json:"symbols,omitempty"`
	RemovedProfit *float64 `json:"removed_profit,omitempty"`
	Profit        *float64 `json:"profit,omitempty"`
	ProfitPct     *float64 `json:"profit_pct,omitempty"`
	Reason        string   `json:"reason,omitempty"`
}

// RunCardTrade is one filled order, amounts in the base currency.
type RunCardTrade struct {
	Symbol string // instrument identity
	Key    string // stable tie-break of orders with equal profit
	Profit float64
	Fee    float64
	// Funding is positive when paid.
	Funding float64
}

// RunCardInput is what the robustness figures are computed from.
type RunCardInput struct {
	Trades []RunCardTrade
	// DailyReturns are the returns between observation-day closes, AnnualDays their number per year.
	DailyReturns []float64
	AnnualDays   float64
	TotalInvest  float64
	Liquidated   bool
	FXIncomplete bool
}

// NewRunCardRobustness computes the robustness block; a figure that cannot be given carries a reason instead.
func NewRunCardRobustness(in RunCardInput) RunCardRobustness {
	trades := slices.Clone(in.Trades)
	slices.SortFunc(trades, func(a, b RunCardTrade) int {
		return cmp.Or(cmp.Compare(b.Profit, a.Profit), cmp.Compare(a.Key, b.Key), cmp.Compare(a.Symbol, b.Symbol),
			cmp.Compare(a.Fee, b.Fee), cmp.Compare(a.Funding, b.Funding))
	})
	total, fees, funding := 0.0, 0.0, 0.0
	bySymbol := map[string]float64{}
	for _, t := range trades {
		total += t.Profit
		fees += t.Fee
		funding += t.Funding
		bySymbol[t.Symbol] += t.Profit
	}
	blocked := ""
	switch {
	case in.Liquidated:
		blocked = RunCardLiquidated
	case in.FXIncomplete:
		blocked = RunCardFXIncomplete
	case len(trades) == 0:
		blocked = RunCardNoOrders
	}
	pct := func(v float64) *float64 {
		if !(in.TotalInvest > 0) {
			return nil
		}
		return finiteRef(v * 100 / in.TotalInvest)
	}
	out := RunCardRobustness{SharpeInterval: sharpeInterval(in), ZeroCost: RunCardZeroCost{Estimate: true, Reason: blocked}}
	if blocked == "" {
		profit := total + fees + funding
		out.ZeroCost.FeesAdded, out.ZeroCost.FundingAdded = finiteRef(fees), finiteRef(funding)
		out.ZeroCost.Profit, out.ZeroCost.ProfitPct = finiteRef(profit), pct(profit)
	}

	symbols := make([]string, 0, len(bySymbol))
	for name := range bySymbol {
		symbols = append(symbols, name)
	}
	slices.SortFunc(symbols, func(a, b string) int {
		return cmp.Or(cmp.Compare(bySymbol[b], bySymbol[a]), cmp.Compare(a, b))
	})
	without := func(kind string, k, count int, tooFew string, at func(i int) (string, float64)) {
		item := RunCardWithout{Estimate: true, Kind: kind, K: k, Reason: blocked}
		if item.Reason == "" && count <= k {
			item.Reason = tooFew
		}
		if item.Reason == "" {
			removed := 0.0
			for i := 0; i < k; i++ {
				name, profit := at(i)
				if !(profit > 0) {
					break
				}
				item.Removed++
				removed += profit
				if name != "" {
					item.Symbols = append(item.Symbols, name)
				}
			}
			if item.Removed == 0 {
				item.Reason = RunCardNoProfitableContributor
			} else {
				item.RemovedProfit = finiteRef(removed)
				item.Profit, item.ProfitPct = finiteRef(total-removed), pct(total-removed)
			}
		}
		out.WithoutTop = append(out.WithoutTop, item)
	}
	symbolAt := func(i int) (string, float64) { return symbols[i], bySymbol[symbols[i]] }
	without(RunCardTopSymbols, 1, len(symbols), RunCardTooFewSymbols, symbolAt)
	without(RunCardTopSymbols, 3, len(symbols), RunCardTooFewSymbols, symbolAt)
	without(RunCardTopTrades, 5, len(trades), RunCardTooFewTrades, func(i int) (string, float64) {
		return "", trades[i].Profit
	})
	return out
}

func sharpeInterval(in RunCardInput) RunCardSharpe {
	n := len(in.DailyReturns)
	out := RunCardSharpe{Method: "circular_block_bootstrap", Level: RunCardSharpeLevel, Samples: n,
		Resamples: RunCardSharpeResamples, Seed: RunCardSharpeSeed, AnnualDays: in.AnnualDays}
	switch {
	case n < RunCardSharpeMinDays:
		out.Reason = RunCardTooFewObservations
	case !(in.AnnualDays > 0):
		out.Reason = RunCardNoAnnualDays
	case !varies(in.DailyReturns):
		out.Reason = RunCardZeroVariance
	}
	if out.Reason != "" {
		return out
	}
	out.BlockLen = stats.BootstrapBlockLen(n)
	lower, upper, ok := stats.BlockBootstrapSharpe(in.DailyReturns, in.AnnualDays, out.BlockLen,
		RunCardSharpeResamples, RunCardSharpeSeed, RunCardSharpeLevel)
	if !ok {
		out.Reason = RunCardTooFewObservations
		return out
	}
	out.Sharpe = finiteRef(stats.AnnualSharpe(in.DailyReturns, in.AnnualDays))
	out.Lower, out.Upper = finiteRef(lower), finiteRef(upper)
	return out
}

func varies(values []float64) bool {
	return slices.ContainsFunc(values, func(v float64) bool { return v != values[0] })
}

func finiteRef(v float64) *float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return nil
	}
	return &v
}

// WriteRunCard writes run_card.json into dir, whole or not at all.
func WriteRunCard(dir string, card *RunCard) error {
	if err := WriteDetail(filepath.Join(dir, RunCardFile), card); err != nil {
		return err
	}
	return nil
}
