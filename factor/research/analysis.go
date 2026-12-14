package research

import (
	"errors"
	"fmt"
	"slices"
	"sort"

	fcore "github.com/banbox/banbot/factor/core"
	"github.com/banbox/banbot/pkg/stats"
)

// AnalysisSchemaVersion is the schema_version of Analysis, the stable single-factor analysis result
// (`banbot tool factor-analysis --json`). Adding a field does not bump it; renaming, removing or re-defining one does.
const AnalysisSchemaVersion = 1

// AnalysisQuantiles is the number of factor-value buckets of the quantile returns (quintiles).
const AnalysisQuantiles = 5

// Analysis is the single-factor analysis of one factor run: per strategy and factor column, the information
// coefficient (IC) and rank IC per label horizon, the mean label return of each factor-value quantile, and the
// turnover of the top quantile. It is built from the per-decision evaluation reports Evaluate produced during the
// run (events.jsonl) and aggregated by the same Accumulator the run summary uses, so the means and IR equal
// run.json's Summary. Numbers that are not available (too few pairs, constant column) are null, never 0.
type Analysis struct {
	SchemaVersion int                `json:"schema_version"`
	Quantiles     int                `json:"quantiles"`
	Strategies    []StrategyAnalysis `json:"strategies"`
}

// StrategyAnalysis is the analysis of the evaluations one strategy wrote. StrategyID is empty for events written
// before the evaluation events carried it.
type StrategyAnalysis struct {
	StrategyID  string           `json:"strategy_id"`
	Evaluations int              `json:"evaluations"`
	Columns     []ColumnAnalysis `json:"columns"`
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
	Label         string          `json:"label"`
	Sections      int             `json:"sections"`
	MeanIC        *float64        `json:"mean_ic"`
	MeanRankIC    *float64        `json:"mean_rank_ic"`
	ICIR          *float64        `json:"ic_ir"`
	RankICIR      *float64        `json:"rank_ic_ir"`
	QuantileMeans []*float64      `json:"quantile_means"`
	Series        []SectionResult `json:"series"`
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
	Monotonicity    *float64   `json:"monotonicity"`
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

// BuildStrategyAnalysis aggregates the evaluation reports of one strategy. Reports are ordered by decision time;
// two reports of the same decision time are an error (one cross section per decision).
func BuildStrategyAnalysis(strategyID string, reports []Report) (StrategyAnalysis, error) {
	out := StrategyAnalysis{StrategyID: strategyID, Evaluations: len(reports), Columns: []ColumnAnalysis{}}
	if len(reports) == 0 {
		return out, nil
	}
	reports = slices.Clone(reports)
	sort.SliceStable(reports, func(i, j int) bool { return reports[i].DecisionTime < reports[j].DecisionTime })
	colSet := map[string]map[string]bool{}
	for i, r := range reports {
		if i > 0 && r.DecisionTime == reports[i-1].DecisionTime {
			return out, fmt.Errorf("research: two evaluation reports at decision time %d", r.DecisionTime)
		}
		for name, m := range r.Columns {
			if colSet[name] == nil {
				colSet[name] = map[string]bool{}
			}
			for label := range m.Labels {
				colSet[name][label] = true
			}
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
	sort.Strings(labelNames)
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
		for _, r := range reports {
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
			la := LabelAnalysis{Label: label, Sections: s.Sections, ICIR: numPtr(s.ICIR), RankICIR: numPtr(s.RankICIR),
				QuantileMeans: numPtrs(s.QuintileMean[:]), Series: []SectionResult{}}
			if s.Sections > 0 {
				ic, rank := s.MeanIC, s.MeanRankIC
				la.MeanIC, la.MeanRankIC = &ic, &rank
			}
			for _, r := range reports {
				lm, ok := r.Columns[name].Labels[label]
				if !ok {
					continue
				}
				la.Series = append(la.Series, SectionResult{DecisionTime: r.DecisionTime, AsOf: r.AsOf, Pairs: lm.Pairs,
					IC: numPtr(lm.IC), RankIC: numPtr(lm.RankIC), QuantileReturns: numPtrs(lm.QuintileReturns[:]),
					Monotonicity: numPtr(lm.Monotonicity)})
			}
			col.Labels = append(col.Labels, la)
		}
		out.Columns = append(out.Columns, col)
	}
	return out, nil
}
