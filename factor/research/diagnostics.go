package research

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"sort"

	fcore "github.com/banbox/banbot/factor/core"
	fportfolio "github.com/banbox/banbot/factor/portfolio"
	"github.com/banbox/banbot/pkg/stats"
	"github.com/banbox/banbot/pkg/stats/risk"
)

type LabelMetrics struct {
	// HorizonMS is the label's return horizon (EndAt-BeginAt); it orders labels into a decay curve.
	HorizonMS       int64
	Pairs           int
	IC, RankIC      fcore.Numeric
	QuintileReturns []fcore.Numeric // one entry per factor-value quantile (EvaluationSpec.Quantiles), lowest values first
	Monotonicity    fcore.Numeric
	LagIC           []LagIC        `json:",omitempty"` // EvaluationSpec.Lagged
	Groups          []GroupMetrics `json:",omitempty"` // EvaluationSpec.Groups
	Layers          *LayerSection  `json:",omitempty"` // EvaluationSpec.Layers
}
type ColumnMetrics struct {
	Expected, Valid     int
	Coverage            float64
	Missing             map[fcore.Validity]int
	Labels              map[string]LabelMetrics
	TopQuintileTurnover float64
	RankAutocorrelation fcore.Numeric
	LagAutocorrelation  []LagValue `json:",omitempty"` // EvaluationSpec.Lagged
	RiskExposures       map[string]fcore.Numeric
}
type Correlation struct {
	Left, Right string
	Pairs       int
	Value       fcore.Numeric
}
type Performance struct {
	Label                 string
	Kind                  LabelKind
	Gross, Net            fcore.Numeric
	OneWayTurnover, Costs float64
}
type Report struct {
	SnapshotID         string
	DecisionTime, AsOf int64
	Columns            map[string]ColumnMetrics
	Correlations       []Correlation
	FactorReturns      []FactorReturnSection `json:",omitempty"`
	Performance        Performance
	Diagnostics        []fportfolio.Diagnostic
}
type EvaluationSpec struct {
	AsOf                            int64
	PrimaryLabel                    string
	CostRate                        float64 // fee+slippage per traded notional / frozen strategy NAV
	CurrentWeights, PreviousWeights map[int32]float64
	PreviousColumns                 map[string]map[int32]fcore.Numeric
	Exposures                       map[string]map[int32]fcore.Numeric
	// Quantiles is the number of factor-value buckets; 0 means AnalysisQuantiles.
	Quantiles int
	// Lagged holds the factor columns frozen Lag decisions before this one, for the execution-delay scan.
	Lagged []LaggedColumns
	// Groups maps instruments to their group (sector, board...) as visible at the decision; nil disables the split.
	Groups map[int32]string
	// Layers carries the quantile portfolios from one evaluation to the next of the same label; nil disables them.
	Layers *LayerBook
	// layerSpans is the time data of the visible labels, filled by Evaluate for the layers.
	layerSpans map[string]layerSpan
}

func (s EvaluationSpec) quantiles() int {
	if s.Quantiles == 0 {
		return AnalysisQuantiles
	}
	return s.Quantiles
}

// ValidateQuantiles checks a configured quantile count (0 = default).
func ValidateQuantiles(n int) error {
	if n != 0 && (n < 2 || n > MaxAnalysisQuantiles) {
		return fmt.Errorf("research: quantiles must be between 2 and %d, got %d", MaxAnalysisQuantiles, n)
	}
	return nil
}

type pair struct {
	sid  int32
	x, y float64
}

func invalid() fcore.Numeric { return fcore.Numeric{Validity: fcore.Missing} }
func correlation(points []pair, rank bool) fcore.Numeric {
	if len(points) < 2 {
		return invalid()
	}
	xs, ys := make([]float64, len(points)), make([]float64, len(points))
	for i, p := range points {
		if !finiteValues(p.x, p.y) {
			return invalid()
		}
		xs[i], ys[i] = p.x, p.y
	}
	if rank {
		xs = ranks(xs)
		ys = ranks(ys)
	}
	risk.CenterScaled(xs)
	risk.CenterScaled(ys)
	vx, vy, c := 0.0, 0.0, 0.0
	for i := range xs {
		dx, dy := xs[i], ys[i]
		vx += dx * dx
		vy += dy * dy
		c += dx * dy
	}
	if vx == 0 || vy == 0 {
		return invalid()
	}
	value := c / math.Sqrt(vx) / math.Sqrt(vy)
	if !finiteValues(value) {
		return invalid()
	}
	return fcore.Numeric{Value: max(-1, min(1, value)), Validity: fcore.Valid}
}
func ranks(values []float64) []float64 {
	order := make([]int, len(values))
	for i := range order {
		order[i] = i
	}
	sort.Slice(order, func(i, j int) bool { return values[order[i]] < values[order[j]] })
	out := make([]float64, len(values))
	for start := 0; start < len(order); {
		end := start + 1
		for end < len(order) && values[order[end]] == values[order[start]] {
			end++
		}
		r := float64(start+end-1) / 2
		for _, i := range order[start:end] {
			out[i] = r
		}
		start = end
	}
	return out
}
func paired(sids []int32, a, b map[int32]fcore.Numeric) []pair {
	var rows []pair
	for _, sid := range sids {
		if valid(a[sid]) && valid(b[sid]) {
			rows = append(rows, pair{sid, a[sid].Value, b[sid].Value})
		}
	}
	return rows
}
func topQuantile(sids []int32, values map[int32]fcore.Numeric, quantiles int) map[int32]bool {
	var rows []pair
	for _, sid := range sids {
		if valid(values[sid]) {
			rows = append(rows, pair{sid, values[sid].Value, 0})
		}
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].x != rows[j].x {
			return rows[i].x > rows[j].x
		}
		return rows[i].sid < rows[j].sid
	})
	set := make(map[int32]bool)
	for _, row := range rows[:(len(rows)+quantiles-1)/quantiles] {
		set[row.sid] = true
	}
	return set
}

// Evaluate ranks the frozen Evaluation universe before joining realized labels.
// Missing future labels affect pair counts, never inference ranks or buckets.
func Evaluate(frame fcore.Frame, universe fcore.Universe, labels []Label, spec EvaluationSpec) (Report, error) {
	if spec.AsOf < frame.DecisionTime || spec.CostRate < 0 || !stats.IsFinite(spec.CostRate) {
		return Report{}, errors.New("research: invalid diagnostic as-of/cost")
	}
	if err := ValidateQuantiles(spec.Quantiles); err != nil {
		return Report{}, err
	}
	sids := uniqueSIDs(universe.Evaluation)
	names := make([]string, 0, len(frame.Values))
	for name := range frame.Values {
		names = append(names, name)
	}
	sort.Strings(names)
	report := Report{SnapshotID: frame.SnapshotID, DecisionTime: frame.DecisionTime, AsOf: spec.AsOf, Columns: make(map[string]ColumnMetrics)}
	if universe.Static {
		report.Diagnostics = append(report.Diagnostics, fportfolio.Diagnostic{Code: "static-universe", Detail: "static membership may contain survivorship bias"})
	}
	byLabel, labelKinds, err := visibleLabels(frame, labels, spec)
	if err != nil {
		return Report{}, err
	}
	horizons := make(map[string]int64, len(byLabel))
	for _, label := range labels {
		if _, visible := byLabel[label.Name]; visible {
			horizons[label.Name] = label.EndAt - label.BeginAt
		}
	}
	if spec.Layers != nil {
		spec.layerSpans = layerSpans(frame.DecisionTime, labels, spec)
	}
	for _, name := range names {
		report.Columns[name] = columnMetrics(name, frame.Values[name], sids, byLabel, spec)
		for label, lm := range report.Columns[name].Labels {
			lm.HorizonMS = horizons[label]
			report.Columns[name].Labels[label] = lm
		}
	}
	for i, left := range names {
		for _, right := range names[i+1:] {
			p := paired(sids, frame.Values[left], frame.Values[right])
			report.Correlations = append(report.Correlations, Correlation{left, right, len(p), correlation(p, false)})
		}
	}
	report.FactorReturns = factorReturnSections(names, frame.Values, sids, byLabel)
	if err := fillPerformance(&report, spec, byLabel, labelKinds); err != nil {
		return Report{}, err
	}
	return report, nil
}

// visibleLabels validates label chronology and indexes the resolved labels
// visible at spec.AsOf for the frame's decision time by label name and SID.
func visibleLabels(frame fcore.Frame, labels []Label, spec EvaluationSpec) (map[string]map[int32]fcore.Numeric, map[string]LabelKind, error) {
	byLabel := make(map[string]map[int32]fcore.Numeric)
	labelKinds := make(map[string]LabelKind)
	for _, label := range labels {
		if label.Name == "" || label.SID <= 0 || label.DecisionTime <= 0 || label.BeginAt < label.DecisionTime || label.EndAt <= label.BeginAt || label.MatureAt < label.EndAt || label.AvailableAt <= 0 || (label.Resolved && label.AvailableAt < label.MatureAt) || (label.Kind != ExecutableReturn && label.Kind != CloseToClose) || (label.Kind == ExecutableReturn && label.BeginAt <= label.DecisionTime) || (label.Kind == CloseToClose && label.BeginAt != label.DecisionTime) {
			return nil, nil, errors.New("research: invalid diagnostic label chronology")
		}
		if label.Resolved && label.DecisionTime == frame.DecisionTime && label.MatureAt <= spec.AsOf && label.AvailableAt <= spec.AsOf {
			if kind, ok := labelKinds[label.Name]; ok && kind != label.Kind {
				return nil, nil, errors.New("research: inconsistent label kind")
			}
			labelKinds[label.Name] = label.Kind
			if byLabel[label.Name] == nil {
				byLabel[label.Name] = make(map[int32]fcore.Numeric)
			}
			if _, exists := byLabel[label.Name][label.SID]; exists {
				return nil, nil, errors.New("research: duplicate diagnostic label")
			}
			byLabel[label.Name][label.SID] = label.Value
		}
	}
	return byLabel, labelKinds, nil
}

// columnMetrics computes coverage, label, autocorrelation and exposure
// diagnostics of one factor column over the frozen evaluation SIDs.
func columnMetrics(name string, values map[int32]fcore.Numeric, sids []int32, byLabel map[string]map[int32]fcore.Numeric, spec EvaluationSpec) ColumnMetrics {
	m := ColumnMetrics{Expected: len(sids), Missing: make(map[fcore.Validity]int), Labels: make(map[string]LabelMetrics), RiskExposures: make(map[string]fcore.Numeric)}
	var ordered []pair
	for _, sid := range sids {
		n, exists := values[sid]
		if !exists {
			n.Validity = fcore.Missing
		}
		if valid(n) {
			m.Valid++
			ordered = append(ordered, pair{sid, n.Value, 0})
		} else {
			kind := n.Validity
			switch kind {
			case fcore.Missing, fcore.Null, fcore.NonFinite, fcore.NotNumeric, fcore.Warmup:
			default:
				kind = fcore.NotNumeric
			}
			m.Missing[kind]++
		}
	}
	if m.Expected > 0 {
		m.Coverage = float64(m.Valid) / float64(m.Expected)
	}
	sort.Slice(ordered, func(i, j int) bool {
		if ordered[i].x != ordered[j].x {
			return ordered[i].x < ordered[j].x
		}
		return ordered[i].sid < ordered[j].sid
	})
	for label, returns := range byLabel {
		lm := labelMetrics(sids, values, ordered, returns, spec.quantiles())
		lm.LagIC = lagICs(name, sids, returns, spec.Lagged)
		lm.Groups = groupMetrics(sids, values, returns, spec.Groups)
		lm.Layers = spec.Layers.section(name, label, ordered, returns, spec)
		m.Labels[label] = lm
	}
	m.LagAutocorrelation = lagAutocorrelations(name, sids, values, spec.Lagged)
	if previous := spec.PreviousColumns[name]; previous != nil {
		m.RankAutocorrelation = correlation(paired(sids, previous, values), true)
		before, after := topQuantile(sids, previous, spec.quantiles()), topQuantile(sids, values, spec.quantiles())
		overlap := 0
		for sid := range after {
			if before[sid] {
				overlap++
			}
		}
		if size := max(len(before), len(after)); size > 0 {
			m.TopQuintileTurnover = 1 - float64(overlap)/float64(size)
		}
	}
	for exposure, xs := range spec.Exposures {
		m.RiskExposures[exposure] = correlation(paired(sids, values, xs), false)
	}
	return m
}

// labelMetrics computes IC, rank IC and quantile returns of one label against
// the value-ordered column.
func labelMetrics(sids []int32, values map[int32]fcore.Numeric, ordered []pair, returns map[int32]fcore.Numeric, quantiles int) LabelMetrics {
	p := paired(sids, values, returns)
	lm := LabelMetrics{Pairs: len(p), IC: correlation(p, false), RankIC: correlation(p, true), QuintileReturns: make([]fcore.Numeric, quantiles)}
	for i := range lm.QuintileReturns {
		lm.QuintileReturns[i] = invalid()
	}
	sums, counts := make([]float64, quantiles), make([]int, quantiles)
	for i, row := range ordered {
		bucket := QuantileBucket(i, len(ordered), quantiles)
		if n := returns[row.sid]; valid(n) {
			sums[bucket] += n.Value
			counts[bucket]++
		}
	}
	var monotonic []pair
	for i, n := range counts {
		if n > 0 {
			lm.QuintileReturns[i] = fcore.Numeric{Value: sums[i] / float64(n), Validity: fcore.Valid}
			monotonic = append(monotonic, pair{x: float64(i + 1), y: lm.QuintileReturns[i].Value})
		}
	}
	lm.Monotonicity = correlation(monotonic, false)
	return lm
}

// fillPerformance computes turnover, costs and gross/net return of the
// current weights against the primary label.
func fillPerformance(report *Report, spec EvaluationSpec, byLabel map[string]map[int32]fcore.Numeric, labelKinds map[string]LabelKind) error {
	weights := make(map[int32]bool)
	for sid := range spec.CurrentWeights {
		weights[sid] = true
	}
	for sid := range spec.PreviousWeights {
		weights[sid] = true
	}
	delta := 0.0
	gross := 0.0
	complete := true
	// sorted keys: float sums over map order differ in the last digits between identical runs (issue 112)
	for _, sid := range slices.Sorted(maps.Keys(weights)) {
		w, old := spec.CurrentWeights[sid], spec.PreviousWeights[sid]
		if !stats.IsFinite(w) || !stats.IsFinite(old) {
			return errors.New("research: nonfinite performance weight")
		}
		delta += math.Abs(w - old)
		if w != 0 {
			r := byLabel[spec.PrimaryLabel][sid]
			if !valid(r) {
				complete = false
			} else {
				gross += w * r.Value
			}
		}
	}
	report.Performance = Performance{Label: spec.PrimaryLabel, Kind: labelKinds[spec.PrimaryLabel], Gross: invalid(), Net: invalid(), OneWayTurnover: delta / 2, Costs: spec.CostRate * delta}
	if report.Performance.Kind == CloseToClose {
		report.Diagnostics = append(report.Diagnostics, fportfolio.Diagnostic{Code: "statistical-performance", Detail: "close-to-close evaluation is not an executable return claim"})
	}
	if complete {
		report.Performance.Gross = fcore.Numeric{Value: gross, Validity: fcore.Valid}
		report.Performance.Net = fcore.Numeric{Value: gross - report.Performance.Costs, Validity: fcore.Valid}
	} else {
		report.Diagnostics = append(report.Diagnostics, fportfolio.Diagnostic{Code: "missing-performance-label", Detail: "a nonzero position has no matured visible realized return"})
	}
	return nil
}

type running struct {
	Count    int
	Mean, M2 float64
}

func (s *running) add(x float64) {
	s.Count++
	delta := x - s.Mean
	s.Mean += delta / float64(s.Count)
	s.M2 += delta * (x - s.Mean)
}

// noiseFloor is the relative size below which a spread or a coefficient is the rounding error of its inputs.
const noiseFloor = 1e-12

// std is the sample standard deviation; false when it is undefined or only the rounding error of a constant series
// (a ratio over it would be an arbitrary huge number that differs between CPU architectures).
func (s running) std() (float64, bool) {
	if s.Count < 2 || s.M2 <= 0 {
		return 0, false
	}
	std := math.Sqrt(s.M2 / float64(s.Count-1))
	return std, std > noiseFloor*math.Abs(s.Mean)
}

func (s running) ir() fcore.Numeric {
	std, ok := s.std()
	if !ok {
		return invalid()
	}
	return fcore.Numeric{Value: s.Mean / std, Validity: fcore.Valid}
}

type SeriesSummary struct {
	Sections           int
	MeanIC, MeanRankIC float64
	ICIR, RankICIR     fcore.Numeric
	QuintileMean       []fcore.Numeric // one entry per quantile
}
type accumulatorSlot struct {
	ic, rank     running
	q            []running
	lastDecision int64
}

// Accumulator stores O(columns*label horizons) scalar summaries, no panels.
type Accumulator struct {
	slots map[string]map[string]*accumulatorSlot
}

func NewAccumulator(columns, labelNames []string) (*Accumulator, error) {
	if len(columns) == 0 || len(labelNames) == 0 {
		return nil, errors.New("research: accumulator dimensions required")
	}
	a := &Accumulator{slots: make(map[string]map[string]*accumulatorSlot)}
	for _, c := range columns {
		if c == "" {
			return nil, errors.New("research: empty report column")
		}
		a.slots[c] = make(map[string]*accumulatorSlot)
		for _, l := range labelNames {
			if l == "" {
				return nil, errors.New("research: empty label name")
			}
			a.slots[c][l] = &accumulatorSlot{}
		}
	}
	return a, nil
}
func (a *Accumulator) Add(r Report) error {
	if r.DecisionTime <= 0 {
		return errors.New("research: invalid report decision time")
	}
	for name, m := range r.Columns {
		slots, exists := a.slots[name]
		if !exists {
			return errors.New("research: undeclared accumulator column")
		}
		for label := range m.Labels {
			if slots[label] == nil {
				return errors.New("research: undeclared accumulator horizon")
			}
			if r.DecisionTime <= slots[label].lastDecision {
				return errors.New("research: repeated/out-of-order report for column/horizon")
			}
			if n := len(slots[label].q); n > 0 && n != len(m.Labels[label].QuintileReturns) {
				return errors.New("research: quantile count changed between reports")
			}
		}
	}
	for name, m := range r.Columns {
		for label, lm := range m.Labels {
			s := a.slots[name][label]
			s.lastDecision = r.DecisionTime
			if valid(lm.IC) {
				s.ic.add(lm.IC.Value)
			}
			if valid(lm.RankIC) {
				s.rank.add(lm.RankIC.Value)
			}
			if s.q == nil {
				s.q = make([]running, len(lm.QuintileReturns))
			}
			for i, n := range lm.QuintileReturns {
				if valid(n) {
					s.q[i].add(n.Value)
				}
			}
		}
	}
	return nil
}
func (a *Accumulator) Summary() map[string]map[string]SeriesSummary {
	out := make(map[string]map[string]SeriesSummary)
	for c, labels := range a.slots {
		out[c] = make(map[string]SeriesSummary)
		for name, s := range labels {
			v := SeriesSummary{Sections: s.ic.Count, MeanIC: s.ic.Mean, MeanRankIC: s.rank.Mean, ICIR: s.ic.ir(), RankICIR: s.rank.ir(), QuintileMean: make([]fcore.Numeric, max(len(s.q), a.quantiles()))}
			for i := range v.QuintileMean {
				v.QuintileMean[i] = invalid()
			}
			for i, q := range s.q {
				if q.Count > 0 {
					v.QuintileMean[i] = fcore.Numeric{Value: q.Mean, Validity: fcore.Valid}
				}
			}
			out[c][name] = v
		}
	}
	return out
}

// quantiles is the bucket count of the reports seen so far, the default before any.
func (a *Accumulator) quantiles() int {
	for _, labels := range a.slots {
		for _, s := range labels {
			if len(s.q) > 0 {
				return len(s.q)
			}
		}
	}
	return AnalysisQuantiles
}
func (a *Accumulator) Slots() int {
	n := 0
	for _, labels := range a.slots {
		n += len(labels)
	}
	return n
}

// Decay exposes horizon-specific IC without claiming independent samples or
// statistically robust significance for overlapping labels.
func (m ColumnMetrics) Decay() map[string]fcore.Numeric {
	out := make(map[string]fcore.Numeric)
	for name, l := range m.Labels {
		out[name] = l.IC
	}
	return out
}
