package research

import (
	"errors"
	"slices"
	"sort"

	fcore "github.com/banbox/banbot/factor/core"
	"github.com/banbox/banbot/pkg/stats"
)

// AnalysisSchemaVersion is the schema_version of Analysis, the stable single-factor analysis result
// (`banbot tool factor-analysis --json`). Adding a field does not bump it; renaming, removing or re-defining one does.
const AnalysisSchemaVersion = 1

// AnalysisQuantiles is the default number of factor-value buckets of the quantile returns (quintiles);
// MaxAnalysisQuantiles bounds a configured count.
const (
	AnalysisQuantiles    = 5
	MaxAnalysisQuantiles = 50
)

// Analysis is the single-factor analysis of one factor run: per strategy and factor column, the information
// coefficient (IC) and rank IC per label horizon, the mean label return of each factor-value quantile, and the
// turnover of the top quantile. It is built from the per-decision evaluation reports Evaluate produced during the
// run (events.jsonl) and aggregated by the same Accumulator the run summary uses, so the means and IR equal
// run.json's Summary. Numbers that are not available (too few pairs, constant column) are null, never 0.
type Analysis struct {
	SchemaVersion int                `json:"schema_version"`
	Quantiles     int                `json:"quantiles"`
	Strategies    []StrategyAnalysis `json:"strategies"`
	// Issues are the typed problems the run reported (run-completed events), e.g. factor_grid_misaligned when the
	// decision grid and the stored bars disagree; empty for a clean run. A run with an error issue has no
	// evaluations: read this before concluding the factor is empty.
	Issues []Issue `json:"issues"`
	// Incomplete lists the strategies with decisions that had no complete input snapshot (run-completed events);
	// such decisions are not evaluated, so a run whose decisions are all incomplete has no evaluations.
	Incomplete []StrategyIncomplete `json:"incomplete,omitempty"`
}

// StrategyIncomplete summarizes the rejected decisions of one strategy and the input streams behind them.
type StrategyIncomplete struct {
	StrategyID string             `json:"strategy_id"`
	Decisions  int                `json:"decisions"`
	Incomplete int                `json:"incomplete"`
	Streams    []IncompleteStream `json:"streams"`
}

// IncompleteStream counts, for one input stream, the rejected decisions where its row was missing or unusable.
// FoundEventMS and WantEventMS are the first unusable row's bar end and the decision time it had to equal.
type IncompleteStream struct {
	SID          int32  `json:"sid"`
	Source       string `json:"source"`
	Timeframe    string `json:"timeframe"`
	Missing      int    `json:"missing"`
	Invalid      int    `json:"invalid"`
	FirstGridMS  int64  `json:"first_grid_ms"`
	LastGridMS   int64  `json:"last_grid_ms"`
	FoundEventMS int64  `json:"found_event_ms,omitempty"`
	WantEventMS  int64  `json:"want_event_ms,omitempty"`
}

// StrategyAnalysis is the analysis of the evaluations one strategy wrote. StrategyID is empty for events written
// before the evaluation events carried it.
type StrategyAnalysis struct {
	StrategyID string `json:"strategy_id"`
	// Evaluations is the number of evaluation events (one per decision and label horizon); Decisions the number of
	// distinct decision times among them.
	Evaluations int              `json:"evaluations"`
	Decisions   int              `json:"decisions"`
	Columns     []ColumnAnalysis `json:"columns"`
	// Portfolio is the realized-label performance of the target weights per label horizon; labels without any
	// position over all decisions are omitted.
	Portfolio []PortfolioAnalysis `json:"portfolio"`
	// Correlations is the cross-sectional correlation between the factor columns.
	Correlations CorrelationMatrix `json:"correlations"`
	// Redundancy clusters highly correlated factor columns; null with fewer than two columns.
	Redundancy *RedundancyAnalysis `json:"redundancy"`
	// FactorReturns are the factor returns of the multivariate cross-sectional regressions per label.
	FactorReturns []FactorReturnAnalysis `json:"factor_returns"`
}

// PortfolioAnalysis is the portfolio-level result of one label: per decision the gross and net (after costs) return of
// the target weights over the label horizon and the one-way turnover against the previous weights. Gross and net are
// null when a nonzero position had no matured label. Close-to-close labels are statistical, not executable returns.
type PortfolioAnalysis struct {
	Label              string           `json:"label"`
	HorizonMS          int64            `json:"horizon_ms"`
	Kind               string           `json:"kind"`
	MeanGross          *float64         `json:"mean_gross"`
	MeanNet            *float64         `json:"mean_net"`
	MeanOneWayTurnover float64          `json:"mean_one_way_turnover"`
	Series             []PortfolioPoint `json:"series"`
}

// PortfolioPoint is the portfolio result at one decision time.
type PortfolioPoint struct {
	DecisionTime   int64    `json:"decision_time"`
	AsOf           int64    `json:"as_of"`
	Gross          *float64 `json:"gross"`
	Net            *float64 `json:"net"`
	OneWayTurnover float64  `json:"one_way_turnover"`
	Costs          float64  `json:"costs"`
}

// CorrelationMatrix is the mean over decisions of the cross-sectional (Pearson) correlation between factor columns.
// Matrix[i][j] and Sections[i][j] follow Columns; the diagonal is 1 over the decisions the column appears in.
// Matrix entries are null where no decision had a valid correlation.
type CorrelationMatrix struct {
	Columns  []string     `json:"columns"`
	Matrix   [][]*float64 `json:"matrix"`
	Sections [][]int      `json:"sections"`
}

// ColumnAnalysis is one factor column (an output of the plan or "score").
type ColumnAnalysis struct {
	Column string `json:"column"`
	// MeanCoverage is the mean share of the evaluation universe with a valid factor value.
	MeanCoverage float64 `json:"mean_coverage"`
	// TopQuantileTurnover is the share of the highest-value quantile that changed between consecutive decisions
	// (0 = same members, 1 = all replaced); null before the second decision.
	TopQuantileTurnover TurnoverStats   `json:"top_quantile_turnover"`
	MeanRankAutocorr    *float64        `json:"mean_rank_autocorrelation"`
	Labels              []LabelAnalysis `json:"labels"`
	// Decay summarizes how the factor fades with horizon and execution delay; null when nothing is measurable.
	Decay *DecayAnalysis `json:"decay"`
}

// TurnoverStats is the top-quantile turnover over the decisions: its mean and the per-decision series.
type TurnoverStats struct {
	Mean   *float64        `json:"mean"`
	Series []TurnoverPoint `json:"series"`
}

// TurnoverPoint is the top-quantile turnover at one decision time.
type TurnoverPoint struct {
	DecisionTime int64   `json:"decision_time"`
	Value        float64 `json:"value"`
}

// LabelAnalysis is the factor's relation to one label (return horizon). The summary fields aggregate the per-decision
// cross sections of Series; QuantileMeans[i] is the mean over decisions of the mean label return of quantile i+1
// (quantile 1 holds the lowest factor values, the last one the highest).
type LabelAnalysis struct {
	Label string `json:"label"`
	// HorizonMS is the label's return horizon, 0 for events written before it was recorded. Labels are ordered by
	// horizon then name, so the entries of one column form the IC decay curve.
	HorizonMS int64 `json:"horizon_ms"`
	// Sections counts the decisions with a valid IC for this label; MaturedSections the decisions whose label had
	// matured and was evaluated; UnmaturedSections the decisions of the strategy evaluated for another horizon
	// but not yet for this one. Unmatured cross sections are excluded from this label's statistics only.
	Sections          int `json:"sections"`
	MaturedSections   int `json:"matured_sections"`
	UnmaturedSections int `json:"unmatured_sections"`
	// MeanLongShort and LongShortIR describe the long-short series (highest minus lowest quantile mean return).
	MeanLongShort *float64   `json:"mean_long_short"`
	LongShortIR   *float64   `json:"long_short_ir"`
	MeanIC        *float64   `json:"mean_ic"`
	MeanRankIC    *float64   `json:"mean_rank_ic"`
	ICIR          *float64   `json:"ic_ir"`
	RankICIR      *float64   `json:"rank_ic_ir"`
	QuantileMeans []*float64 `json:"quantile_means"`
	// ICStats and RankICStats test the mean IC with overlap-robust standard errors; null with too few sections.
	ICStats     *ICStats `json:"ic_stats"`
	RankICStats *ICStats `json:"rank_ic_stats"`
	// Layers is the backtest of the quantile portfolios; null for events written without it.
	Layers *LayeredBacktest `json:"layers"`
	// Groups splits the IC and long-short return by instrument group; empty unless a group is configured.
	Groups []GroupAnalysis `json:"groups"`
	Series []SectionResult `json:"series"`
}

// SectionResult is the cross-sectional result of one decision time: IC and rank IC against the label, and the
// mean label return of each quantile. Pairs is the number of instruments with both a valid factor value and a
// matured label.
type SectionResult struct {
	DecisionTime    int64      `json:"decision_time"`
	AsOf            int64      `json:"as_of"`
	Pairs           int        `json:"pairs"`
	IC              *float64   `json:"ic"`
	RankIC          *float64   `json:"rank_ic"`
	QuantileReturns []*float64 `json:"quantile_returns"`
	// LongShort is the highest quantile's mean label return minus the lowest one's, null when either is missing.
	LongShort    *float64 `json:"long_short"`
	Monotonicity *float64 `json:"monotonicity"`
}

// quantile returns bucket i, invalid when the report has no such bucket.
func (lm LabelMetrics) quantile(i int) fcore.Numeric {
	if i < 0 || i >= len(lm.QuintileReturns) {
		return invalid()
	}
	return lm.QuintileReturns[i]
}

// QuantileCount is the bucket count of the analyzed reports, the default when they hold none.
func (s StrategyAnalysis) QuantileCount() int {
	for _, c := range s.Columns {
		for _, l := range c.Labels {
			if len(l.QuantileMeans) > 0 {
				return len(l.QuantileMeans)
			}
		}
	}
	return AnalysisQuantiles
}

func numPtr(n fcore.Numeric) *float64 {
	if n.Validity != fcore.Valid || !stats.IsFinite(n.Value) {
		return nil
	}
	v := n.Value
	return &v
}

func numPtrs(ns []fcore.Numeric) []*float64 {
	out := make([]*float64, len(ns))
	for i, n := range ns {
		out[i] = numPtr(n)
	}
	return out
}

func meanPtr(sum float64, count int) *float64 {
	if count == 0 {
		return nil
	}
	v := sum / float64(count)
	return &v
}

// BuildStrategyAnalysis aggregates the evaluation reports of one strategy. A decision yields one report per label
// horizon (all with the same decision time) once that horizon matured, so reports are grouped by decision time and a
// horizon that has not matured for a decision simply has no report: that decision is excluded for that horizon only
// (LabelAnalysis.UnmaturedSections). Two reports of the same decision time carrying the same label are an error.
func BuildStrategyAnalysis(strategyID string, reports []Report) (StrategyAnalysis, error) {
	out := StrategyAnalysis{StrategyID: strategyID, Evaluations: len(reports), Columns: []ColumnAnalysis{}, Portfolio: []PortfolioAnalysis{}, FactorReturns: []FactorReturnAnalysis{},
		Correlations: CorrelationMatrix{Columns: []string{}, Matrix: [][]*float64{}, Sections: [][]int{}}}
	if len(reports) == 0 {
		return out, nil
	}
	reports = slices.Clone(reports)
	sort.SliceStable(reports, func(i, j int) bool { return reports[i].DecisionTime < reports[j].DecisionTime })
	// groups[g] are the reports of one decision time; Labels of one column never repeat inside a group.
	var groups [][]Report
	for i, r := range reports {
		if i == 0 || r.DecisionTime != reports[i-1].DecisionTime {
			groups = append(groups, nil)
		}
		groups[len(groups)-1] = append(groups[len(groups)-1], r)
	}
	out.Decisions = len(groups)
	colSet := map[string]map[string]bool{}
	horizons := map[string]int64{}
	matured := map[string]int{}
	for _, group := range groups {
		seen := map[string]bool{}
		for _, r := range group {
			for name, m := range r.Columns {
				if colSet[name] == nil {
					colSet[name] = map[string]bool{}
				}
				for label, lm := range m.Labels {
					colSet[name][label] = true
					if lm.HorizonMS > 0 {
						horizons[label] = lm.HorizonMS
					}
					seen[label] = true
				}
			}
		}
		for label := range seen {
			matured[label]++
		}
	}
	columns := make([]string, 0, len(colSet))
	labelSet := map[string]bool{}
	for name, labels := range colSet {
		columns = append(columns, name)
		for label := range labels {
			labelSet[label] = true
		}
	}
	sort.Strings(columns)
	labelNames := make([]string, 0, len(labelSet))
	for label := range labelSet {
		labelNames = append(labelNames, label)
	}
	sort.Slice(labelNames, func(i, j int) bool {
		if hi, hj := horizons[labelNames[i]], horizons[labelNames[j]]; hi != hj {
			return hi < hj
		}
		return labelNames[i] < labelNames[j]
	})
	if len(labelNames) == 0 {
		return out, errors.New("research: evaluation reports carry no labels")
	}
	acc, err := NewAccumulator(columns, labelNames)
	if err != nil {
		return out, err
	}
	for _, r := range reports {
		if err := acc.Add(r); err != nil {
			return out, err
		}
	}
	summary := acc.Summary()
	for _, name := range columns {
		col := ColumnAnalysis{Column: name, TopQuantileTurnover: TurnoverStats{Series: []TurnoverPoint{}}, Labels: []LabelAnalysis{}}
		var coverage, turnover, autocorr float64
		var covN, turnN, autoN int
		for _, group := range groups {
			// coverage, turnover and autocorrelation do not depend on the label: take the group's first report
			for _, r := range group {
				m, ok := r.Columns[name]
				if !ok {
					continue
				}
				coverage += m.Coverage
				covN++
				// RankAutocorrelation carries a validity state only when a previous decision existed.
				if m.RankAutocorrelation.Validity != 0 {
					col.TopQuantileTurnover.Series = append(col.TopQuantileTurnover.Series, TurnoverPoint{r.DecisionTime, m.TopQuintileTurnover})
					turnover += m.TopQuintileTurnover
					turnN++
					if v := numPtr(m.RankAutocorrelation); v != nil {
						autocorr += *v
						autoN++
					}
				}
				break
			}
		}
		if covN > 0 {
			col.MeanCoverage = coverage / float64(covN)
		}
		col.TopQuantileTurnover.Mean = meanPtr(turnover, turnN)
		col.MeanRankAutocorr = meanPtr(autocorr, autoN)
		for _, label := range labelNames {
			s, ok := summary[name][label]
			if !ok {
				continue
			}
			la := LabelAnalysis{Label: label, HorizonMS: horizons[label], Sections: s.Sections, MaturedSections: matured[label],
				UnmaturedSections: out.Decisions - matured[label], ICIR: numPtr(s.ICIR), RankICIR: numPtr(s.RankICIR),
				QuantileMeans: numPtrs(s.QuintileMean[:]), Series: []SectionResult{}}
			if s.Sections > 0 {
				ic, rank := s.MeanIC, s.MeanRankIC
				la.MeanIC, la.MeanRankIC = &ic, &rank
			}
			var spread running
			for _, r := range reports {
				lm, ok := r.Columns[name].Labels[label]
				if !ok {
					continue
				}
				point := SectionResult{DecisionTime: r.DecisionTime, AsOf: r.AsOf, Pairs: lm.Pairs,
					IC: numPtr(lm.IC), RankIC: numPtr(lm.RankIC), QuantileReturns: numPtrs(lm.QuintileReturns[:]),
					Monotonicity: numPtr(lm.Monotonicity)}
				if hi, lo := numPtr(lm.quantile(len(lm.QuintileReturns)-1)), numPtr(lm.quantile(0)); hi != nil && lo != nil {
					v := *hi - *lo
					point.LongShort = &v
					spread.add(v)
				}
				la.Series = append(la.Series, point)
			}
			if spread.Count > 0 {
				mean := spread.Mean
				la.MeanLongShort = &mean
			}
			la.LongShortIR = numPtr(spread.ir())
			la.ICStats, la.RankICStats = icStats(la.Series, la.HorizonMS, false), icStats(la.Series, la.HorizonMS, true)
			la.Layers = buildLayers(reports, name, label)
			la.Groups = buildGroups(reports, name, label)
			col.Labels = append(col.Labels, la)
		}
		col.Decay = buildDecay(col, groups)
		out.Columns = append(out.Columns, col)
	}
	out.Portfolio = buildPortfolioAnalysis(reports, horizons)
	out.Correlations = buildCorrelationMatrix(groups)
	adjustICStats(&out)
	out.Redundancy = buildRedundancy(out)
	out.FactorReturns = buildFactorReturns(reports, horizons)
	return out, nil
}

// buildPortfolioAnalysis collects Report.Performance per label; labels whose weights never moved and never earned
// anything (no target weights) are left out, because Performance reports a valid zero for an empty portfolio.
func buildPortfolioAnalysis(reports []Report, horizons map[string]int64) []PortfolioAnalysis {
	byLabel := map[string]*PortfolioAnalysis{}
	sums := map[string]*[3]running{}
	active := map[string]bool{}
	for _, r := range reports {
		p := r.Performance
		if p.Label == "" {
			continue
		}
		pa := byLabel[p.Label]
		if pa == nil {
			pa = &PortfolioAnalysis{Label: p.Label, HorizonMS: horizons[p.Label], Kind: string(p.Kind), Series: []PortfolioPoint{}}
			byLabel[p.Label] = pa
			sums[p.Label] = &[3]running{}
		}
		point := PortfolioPoint{DecisionTime: r.DecisionTime, AsOf: r.AsOf, Gross: numPtr(p.Gross), Net: numPtr(p.Net), OneWayTurnover: p.OneWayTurnover, Costs: p.Costs}
		pa.Series = append(pa.Series, point)
		sum := sums[p.Label]
		sum[2].add(p.OneWayTurnover)
		if point.Gross != nil {
			sum[0].add(*point.Gross)
			if *point.Gross != 0 {
				active[p.Label] = true
			}
		}
		if point.Net != nil {
			sum[1].add(*point.Net)
		}
		if p.OneWayTurnover != 0 {
			active[p.Label] = true
		}
	}
	labels := make([]string, 0, len(byLabel))
	for label := range byLabel {
		if active[label] {
			labels = append(labels, label)
		}
	}
	sort.Slice(labels, func(i, j int) bool {
		if hi, hj := byLabel[labels[i]].HorizonMS, byLabel[labels[j]].HorizonMS; hi != hj {
			return hi < hj
		}
		return labels[i] < labels[j]
	})
	out := make([]PortfolioAnalysis, 0, len(labels))
	for _, label := range labels {
		pa, sum := byLabel[label], sums[label]
		if sum[0].Count > 0 {
			mean := sum[0].Mean
			pa.MeanGross = &mean
		}
		if sum[1].Count > 0 {
			mean := sum[1].Mean
			pa.MeanNet = &mean
		}
		pa.MeanOneWayTurnover = sum[2].Mean
		out = append(out, *pa)
	}
	return out
}

// buildCorrelationMatrix averages Report.Correlations over decisions; the correlations do not depend on the label, so
// the first report of a decision that carries them is used.
func buildCorrelationMatrix(groups [][]Report) CorrelationMatrix {
	names := map[string]bool{}
	type key struct{ a, b string }
	sums := map[key]*running{}
	diag := map[string]int{}
	for _, group := range groups {
		for _, r := range group {
			for name := range r.Columns {
				names[name] = true
			}
			for name := range r.Columns {
				diag[name]++
			}
			for _, c := range r.Correlations {
				k := key{c.Left, c.Right}
				if sums[k] == nil {
					sums[k] = &running{}
				}
				if v := numPtr(c.Value); v != nil {
					sums[k].add(*v)
				}
			}
			break
		}
	}
	cm := CorrelationMatrix{Columns: make([]string, 0, len(names))}
	for name := range names {
		cm.Columns = append(cm.Columns, name)
	}
	sort.Strings(cm.Columns)
	n := len(cm.Columns)
	cm.Matrix, cm.Sections = make([][]*float64, n), make([][]int, n)
	for i, a := range cm.Columns {
		cm.Matrix[i], cm.Sections[i] = make([]*float64, n), make([]int, n)
		for j, b := range cm.Columns {
			if i == j {
				one := 1.0
				cm.Matrix[i][j], cm.Sections[i][j] = &one, diag[a]
				continue
			}
			s := sums[key{a, b}]
			if s == nil {
				s = sums[key{b, a}]
			}
			if s != nil && s.Count > 0 {
				mean := s.Mean
				cm.Matrix[i][j], cm.Sections[i][j] = &mean, s.Count
			}
		}
	}
	return cm
}
