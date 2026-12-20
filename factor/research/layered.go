package research

import (
	"encoding/json"
	"errors"
	"math"
	"sort"
	"strconv"

	fcore "github.com/banbox/banbot/factor/core"
	"github.com/banbox/banbot/pkg/stats"
)

// Layered backtest conventions
//   - Each quantile (bucket i*quantiles/len of the ascending factor order, as in labelMetrics) is an equal weighted,
//     fully invested portfolio, rebuilt at every rebalance and held for the label's period [BeginAt, EndAt].
//   - A decision rebalances only when it is at or after the previous rebalance decision + the label horizon, so the
//     realized periods never overlap and compounding them is sound. Other decisions return no section.
//   - A member without a realized label return earns 0 (it stays flat and keeps its weight) and is counted in Missing.
//   - A quantile without members (fewer valid names than buckets) is cash: gross 0, its holdings are sold and the
//     sale is charged; the next non-empty rebalance is a full buy.
//   - Between the end of a period and the next rebalance nothing accrues (the book stays as drifted at the period
//     end, no return in the gap).
//   - Turnover is compared with the previous holdings drifted by their realized returns and renormalized: with
//     dw = sum|w_new - w_drifted|, OneWayTurnover = dw/2 and Cost = CostRate*dw (as fillPerformance); the first buy
//     has dw = 1, so a full build costs CostRate. Net return of a period = gross - cost.
//   - A decision without two distinct factor values does not rebalance: there is no order to bucket, the members
//     would follow the instrument ids (a column such as exposure_scale has one value for the whole section).

// LayerQuantile is one quantile portfolio at one rebalance.
type LayerQuantile struct {
	Members int     // names held; 0 means cash
	Missing int     // members without a realized label return, held flat
	Gross   float64 // equal weighted mean return of the members over the period (missing = 0)
	// OneWayTurnover is sum|dw|/2 against the drifted previous holdings; Cost is CostRate*sum|dw|, a fraction of NAV.
	OneWayTurnover, Cost float64
}

// LayerSection is the rebalance of the quantile portfolios at one evaluated decision.
type LayerSection struct {
	BeginAt, EndAt int64   // the label period the portfolios are held
	CostRate       float64 // of EvaluationSpec
	Quantiles      []LayerQuantile
}

// layerSectionJSON is the event form of a LayerSection: one array per figure, lowest quantile first. An evaluation
// event is written at every decision, so it repeats no key per quantile and leaves out what follows from the rest:
// Missing when no member lacks a return, and the costs (CostRate * 2 * OneWayTurnover).
type layerSectionJSON struct {
	BeginAt, EndAt int64
	CostRate       float64
	Members        []int
	Missing        []int `json:",omitempty"`
	Gross          []float64
	OneWayTurnover []float64
}

func (s LayerSection) MarshalJSON() ([]byte, error) {
	n := len(s.Quantiles)
	out := layerSectionJSON{BeginAt: s.BeginAt, EndAt: s.EndAt, CostRate: s.CostRate, Members: make([]int, n), Gross: make([]float64, n), OneWayTurnover: make([]float64, n)}
	for i, q := range s.Quantiles {
		out.Members[i], out.Gross[i], out.OneWayTurnover[i] = q.Members, q.Gross, q.OneWayTurnover
		if q.Missing > 0 {
			if out.Missing == nil {
				out.Missing = make([]int, n)
			}
			out.Missing[i] = q.Missing
		}
	}
	return json.Marshal(out)
}

func (s *LayerSection) UnmarshalJSON(raw []byte) error {
	var in layerSectionJSON
	if err := json.Unmarshal(raw, &in); err != nil {
		return err
	}
	n := len(in.Members)
	if len(in.Gross) != n || len(in.OneWayTurnover) != n || (in.Missing != nil && len(in.Missing) != n) {
		return errors.New("research: layer section arrays differ in length")
	}
	*s = LayerSection{BeginAt: in.BeginAt, EndAt: in.EndAt, CostRate: in.CostRate, Quantiles: make([]LayerQuantile, n)}
	for i := range s.Quantiles {
		q := LayerQuantile{Members: in.Members[i], Gross: in.Gross[i], OneWayTurnover: in.OneWayTurnover[i], Cost: in.CostRate * (2 * in.OneWayTurnover[i])}
		if in.Missing != nil {
			q.Missing = in.Missing[i]
		}
		s.Quantiles[i] = q
	}
	return nil
}

type holding struct {
	sid int32
	w   float64
}

type layerKey struct{ column, label string }

type layerSlot struct {
	decision int64       // decision time of the last rebalance
	holdings [][]holding // per quantile, drifted by the realized returns and renormalized
}

// LayerBook holds the quantile portfolios of every column and label between evaluations: O(instruments) each.
type LayerBook struct {
	slots   map[layerKey]*layerSlot
	scratch map[int32]float64
}

func NewLayerBook() *LayerBook {
	return &LayerBook{slots: make(map[layerKey]*layerSlot), scratch: make(map[int32]float64)}
}

// layerSpan is the time data of one label at the evaluated decision, filled by Evaluate when layers are enabled.
type layerSpan struct {
	Decision, Begin, End, Horizon int64
}

// layerSpans indexes the visible labels of the frame's decision by name: the earliest begin, the latest end and the
// longest horizon over the instruments.
func layerSpans(decision int64, labels []Label, spec EvaluationSpec) map[string]layerSpan {
	out := make(map[string]layerSpan)
	for _, l := range labels {
		if !l.Resolved || l.DecisionTime != decision || l.MatureAt > spec.AsOf || l.AvailableAt > spec.AsOf {
			continue
		}
		s, ok := out[l.Name]
		if !ok {
			s = layerSpan{Decision: decision, Begin: l.BeginAt, End: l.EndAt}
		}
		s.Begin, s.End, s.Horizon = min(s.Begin, l.BeginAt), max(s.End, l.EndAt), max(s.Horizon, l.EndAt-l.BeginAt)
		out[l.Name] = s
	}
	return out
}

// section advances the portfolios of one column and label; a nil book returns nil.
func (b *LayerBook) section(column, label string, ordered []pair, returns map[int32]fcore.Numeric, spec EvaluationSpec) *LayerSection {
	span, ok := spec.layerSpans[label]
	if b == nil || !ok || len(ordered) == 0 || ordered[0].x == ordered[len(ordered)-1].x || span.Horizon <= 0 {
		return nil
	}
	key := layerKey{column, label}
	quantiles := spec.quantiles()
	slot := b.slots[key]
	if slot == nil {
		slot = &layerSlot{holdings: make([][]holding, quantiles)}
		b.slots[key] = slot
	} else if span.Decision < slot.decision+span.Horizon {
		return nil
	}
	sec := &LayerSection{BeginAt: span.Begin, EndAt: span.End, CostRate: spec.CostRate, Quantiles: make([]LayerQuantile, quantiles)}
	n := len(ordered)
	lo := 0
	for q := 0; q < quantiles; q++ {
		hi := lo
		for hi < n && QuantileBucket(hi, n, quantiles) == q {
			hi++
		}
		sec.Quantiles[q], slot.holdings[q] = b.rebalance(slot.holdings[q], ordered[lo:hi], returns, spec.CostRate)
		lo = hi
	}
	slot.decision = span.Decision
	return sec
}

// rebalance builds the equal weight portfolio of members from the drifted old holdings, and returns its period
// result with the holdings drifted by the period's returns.
func (b *LayerBook) rebalance(old []holding, members []pair, returns map[int32]fcore.Numeric, costRate float64) (LayerQuantile, []holding) {
	var out LayerQuantile
	out.Members = len(members)
	dw := 0.0
	if len(members) == 0 {
		for _, h := range old {
			dw += h.w
		}
		out.OneWayTurnover, out.Cost = dw/2, costRate*dw
		return out, nil
	}
	w := 1 / float64(len(members))
	for _, h := range old {
		b.scratch[h.sid] = h.w
	}
	next := make([]holding, 0, len(members))
	total := 0.0
	for _, m := range members {
		dw += math.Abs(w - b.scratch[m.sid])
		delete(b.scratch, m.sid) // what is left afterwards was sold
		v := w
		if r, ok := returns[m.sid]; ok && valid(r) {
			out.Gross += w * r.Value
			v = max(w*(1+r.Value), 0)
		} else {
			out.Missing++
		}
		total += v
		next = append(next, holding{m.sid, v})
	}
	for _, h := range old {
		if _, sold := b.scratch[h.sid]; sold {
			dw += h.w
			delete(b.scratch, h.sid)
		}
	}
	out.OneWayTurnover, out.Cost = dw/2, costRate*dw
	if !(total > 0) {
		return out, nil // wiped out: the next rebalance is a full buy
	}
	for i := range next {
		next[i].w /= total
	}
	return out, next
}

// LayerStats is the backtest of one quantile portfolio, or of the long-short book. Returns are per rebalance period;
// the statistics use the net returns (gross minus cost). The nav series start at 1 before the first period and have
// one point per entry of LayeredBacktest.DecisionTimes.
type LayerStats struct {
	// Layer is "q1".."qN" (q1 holds the lowest factor values) or "long_short": the highest quantile long and the
	// lowest short with 0.5 notional on each side (gross exposure 1, half of the long_short of the sections), paying
	// the costs of both sides.
	Layer    string    `json:"layer"`
	GrossNav []float64 `json:"gross_nav"`
	NetNav   []float64 `json:"net_nav"`
	// TotalReturn is the final net nav minus 1. AnnualReturn compounds it over the elapsed calendar time; null for
	// a span under 30 days, fewer than 2 periods or a wiped-out nav. AnnualVolatility, Sharpe (risk-free 0) and
	// Sortino scale per-period figures by sqrt(periods per year), periods per year = periods / elapsed years (365
	// days). Sortino divides by sqrt(mean(min(r,0)^2)). All are null when undefined.
	TotalReturn      *float64 `json:"total_return"`
	AnnualReturn     *float64 `json:"annual_return"`
	AnnualVolatility *float64 `json:"annual_volatility"`
	Sharpe           *float64 `json:"sharpe"`
	Sortino          *float64 `json:"sortino"`
	// MaxDrawdown is the largest peak-to-trough fall of the net nav (a positive fraction, peak starts at 1).
	// Calmar is AnnualReturn / MaxDrawdown.
	MaxDrawdown *float64 `json:"max_drawdown"`
	Calmar      *float64 `json:"calmar"`
	// WinRate is the share of periods with a positive net return; ProfitLossRatio is mean win / |mean loss|.
	WinRate         *float64 `json:"win_rate"`
	ProfitLossRatio *float64 `json:"profit_loss_ratio"`
	// MeanTurnover is the mean one-way turnover per rebalance; TotalCost the sum of the per-period costs (fractions of NAV).
	MeanTurnover *float64 `json:"mean_turnover"`
	TotalCost    float64  `json:"total_cost"`
	// MissingReturns counts the member-periods held flat without a label return; EmptyPeriods the periods in cash.
	MissingReturns int `json:"missing_returns"`
	EmptyPeriods   int `json:"empty_periods"`
}

// LayeredBacktest is the net-value backtest of the quantile portfolios of one label. The periods do not overlap:
// the book rebalances at most once per label horizon.
type LayeredBacktest struct {
	Quantiles int `json:"quantiles"`
	Periods   int `json:"periods"`
	// DecisionTimes and EndTimes are the shared time axis: the rebalance decision and the end of its period.
	DecisionTimes []int64      `json:"decision_times"`
	EndTimes      []int64      `json:"end_times"`
	Layers        []LayerStats `json:"layers"`
}

const (
	msPerYear      = 365 * 24 * 3600 * 1000.0
	minLayerSpanMS = 30 * 24 * 3600 * 1000
)

func buildLayers(reports []Report, column, label string) *LayeredBacktest {
	var secs []*LayerSection
	var out LayeredBacktest
	for _, r := range reports {
		sec := r.Columns[column].Labels[label].Layers
		if sec == nil || len(sec.Quantiles) < 2 || (len(secs) > 0 && len(sec.Quantiles) != out.Quantiles) {
			continue
		}
		out.Quantiles = len(sec.Quantiles)
		secs = append(secs, sec)
		out.DecisionTimes = append(out.DecisionTimes, r.DecisionTime)
		out.EndTimes = append(out.EndTimes, sec.EndAt)
	}
	if len(secs) == 0 {
		return nil
	}
	n := len(secs)
	out.Periods = n
	// the series are ordered by decision time
	idx := make([]int, n)
	for i := range idx {
		idx[i] = i
	}
	sort.SliceStable(idx, func(a, b int) bool { return out.DecisionTimes[idx[a]] < out.DecisionTimes[idx[b]] })
	sorted := make([]*LayerSection, n)
	dts, ets := make([]int64, n), make([]int64, n)
	for i, j := range idx {
		sorted[i], dts[i], ets[i] = secs[j], out.DecisionTimes[j], out.EndTimes[j]
	}
	out.DecisionTimes, out.EndTimes = dts, ets
	years := float64(ets[n-1]-dts[0]) / msPerYear
	for q := 0; q < out.Quantiles; q++ {
		series := newLayerSeries(n)
		for _, sec := range sorted {
			p := sec.Quantiles[q]
			series.add(p.Gross, p.Cost, p.OneWayTurnover, p.Missing, p.Members == 0)
		}
		out.Layers = append(out.Layers, series.stats("q"+strconv.Itoa(q+1), years))
	}
	ls := newLayerSeries(n)
	for _, sec := range sorted {
		hi, lo := sec.Quantiles[out.Quantiles-1], sec.Quantiles[0]
		ls.add(.5*(hi.Gross-lo.Gross), .5*(hi.Cost+lo.Cost), .5*(hi.OneWayTurnover+lo.OneWayTurnover), hi.Missing+lo.Missing, hi.Members == 0 || lo.Members == 0)
	}
	out.Layers = append(out.Layers, ls.stats("long_short", years))
	return &out
}

type layerSeries struct {
	gross, net, turnover []float64 // per-period returns and one-way turnover
	cost                 float64
	missing, empty       int
}

func newLayerSeries(n int) *layerSeries {
	return &layerSeries{gross: make([]float64, 0, n), net: make([]float64, 0, n), turnover: make([]float64, 0, n)}
}

func (s *layerSeries) add(gross, cost, turnover float64, missing int, empty bool) {
	s.gross = append(s.gross, math.Max(gross, -1))
	s.net = append(s.net, math.Max(gross-cost, -1))
	s.turnover = append(s.turnover, turnover)
	s.cost += cost
	s.missing += missing
	if empty {
		s.empty++
	}
}

func finitePtr(v float64) *float64 {
	if !stats.IsFinite(v) {
		return nil
	}
	return &v
}

func (s *layerSeries) stats(name string, years float64) LayerStats {
	n := len(s.net)
	out := LayerStats{Layer: name, GrossNav: make([]float64, n), NetNav: make([]float64, n), TotalCost: s.cost, MissingReturns: s.missing, EmptyPeriods: s.empty}
	gross, net, peak, mdd := 1.0, 1.0, 1.0, 0.0
	var all running
	var winSum, lossSum float64
	var wins, losses int
	var downside, turnover float64
	for i := range s.net {
		// capped: an absurd price print compounded to infinity must not make the whole analysis unserializable
		gross = math.Min(gross*(1+s.gross[i]), math.MaxFloat64)
		net = math.Min(net*(1+s.net[i]), math.MaxFloat64)
		out.GrossNav[i], out.NetNav[i] = gross, net
		peak = math.Max(peak, net)
		mdd = math.Max(mdd, 1-net/peak)
		r := s.net[i]
		all.add(r)
		turnover += s.turnover[i]
		if r > 0 {
			wins++
			winSum += r
		} else if r < 0 {
			losses++
			lossSum += r
			downside += r * r
		}
	}
	out.TotalReturn = finitePtr(net - 1)
	out.MaxDrawdown = finitePtr(mdd)
	out.WinRate = finitePtr(float64(wins) / float64(n))
	out.MeanTurnover = finitePtr(turnover / float64(n))
	if wins > 0 && losses > 0 {
		out.ProfitLossRatio = finitePtr(winSum / float64(wins) / math.Abs(lossSum/float64(losses)))
	}
	if n < 2 || years*msPerYear < minLayerSpanMS {
		return out
	}
	perYear := float64(n) / years
	if net > 0 {
		out.AnnualReturn = finitePtr(math.Expm1(math.Log(net) / years))
	}
	std, spread := all.std()
	out.AnnualVolatility = finitePtr(std * math.Sqrt(perYear))
	if spread {
		out.Sharpe = finitePtr(all.Mean / std * math.Sqrt(perYear))
	}
	if dd := math.Sqrt(downside / float64(n)); dd > 0 {
		out.Sortino = finitePtr(all.Mean / dd * math.Sqrt(perYear))
	}
	if out.AnnualReturn != nil && mdd > 0 {
		out.Calmar = finitePtr(*out.AnnualReturn / mdd)
	}
	return out
}
