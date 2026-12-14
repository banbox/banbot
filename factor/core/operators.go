package fcore

import (
	"math"
	"slices"
	"strings"

	fstore "github.com/banbox/banbot/factor/store"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/pkg/stats/risk"
)

// point is one valid observation of a cross-sectional column: the SID, its
// position in the round's sorted active set (the dense column index) and the value.
type point struct {
	sid   int32
	pos   int32
	value float64
}

func comparePoint(a, b point) int {
	if a.value != b.value {
		if a.value < b.value {
			return -1
		}
		return 1
	}
	if a.sid != b.sid {
		if a.sid < b.sid {
			return -1
		}
		return 1
	}
	return 0
}

// validPoints appends the valid reference observations of input, sorted by (value, sid), to buf[:0].
func (rc *roundColumns) validPoints(input []Numeric, buf []point) []point {
	points := buf[:0]
	for _, pos := range rc.refPos {
		if n := input[pos]; n.Validity == Valid {
			points = append(points, point{rc.sids[pos], pos, n.Value})
		}
	}
	slices.SortFunc(points, comparePoint)
	return points
}

func percentile(points []point, q float64) float64 {
	position := q * float64(len(points)-1)
	low := int(position)
	high := int(math.Ceil(position))
	return points[low].value + (points[high].value-points[low].value)*(position-float64(low))
}

// crossSection evaluates one CS node over the round's dense columns, filling rc.cols[index].
func crossSection(node compiledNode, index int, snapshot *Snapshot, rc *roundColumns, side *sideEval, sc *opScratch) {
	input := rc.cols[node.inputs[0]]
	result := rc.alloc(index)
	if strings.HasPrefix(node.spec.Operator, "quantile-group-") {
		evaluateQuantileGroupCS(node, rc, result)
		return
	}
	targets := sc.targets[:0]
	for pos, value := range input {
		result[pos] = value
		if value.Validity == Valid {
			targets = append(targets, point{rc.sids[pos], int32(pos), value.Value})
		}
	}
	sc.targets = targets
	points := rc.validPoints(input, sc.points)
	sc.points = points
	if len(points) == 0 {
		for _, p := range targets {
			result[p.pos] = missingNumeric
		}
		return
	}
	if evaluateSectorCS(node, snapshot, points, targets, result, side) {
		return
	}
	switch node.spec.Operator {
	case "rank", "pct-rank":
		rankWithin(points, targets, result, node.spec.Operator == "pct-rank")
	case "zscore":
		standardize(points, targets, result, true)
	case "robust-zscore", "mad-winsorize":
		robustCS(node, points, targets, result, sc)
	case "multi-residual", "weighted-residual":
		multiResidualCS(node, rc, points, targets, result)
	case "winsorize":
		low := percentile(points, node.spec.Parameters["tail"])
		high := percentile(points, 1-node.spec.Parameters["tail"])
		for _, p := range targets {
			result[p.pos] = numeric(max(low, min(high, p.value)))
		}
	case "quantile":
		value := percentile(points, node.spec.Parameters["q"])
		for _, p := range targets {
			result[p.pos] = numeric(value)
		}
	case "cs-mean", "cs-sum":
		sum := 0.0
		for _, p := range points {
			sum += p.value
		}
		value := sum
		if node.spec.Operator == "cs-mean" {
			value /= float64(len(points))
		}
		for _, p := range targets {
			result[p.pos] = numeric(value)
		}
	case "group-demean", "group-zscore":
		groupCS(node, snapshot, points, targets, result)
	case "residual":
		residualCS(node, rc, points, targets, result)
	}
}

// robustCS: robust-zscore / mad-winsorize: scale by the median absolute deviation.
func robustCS(node compiledNode, points, targets []point, result []Numeric, sc *opScratch) {
	median := percentile(points, .5)
	deviations := sc.deviations[:0]
	for _, p := range points {
		deviations = append(deviations, point{p.sid, p.pos, math.Abs(p.value - median)})
	}
	slices.SortFunc(deviations, func(a, b point) int {
		switch {
		case a.value < b.value:
			return -1
		case a.value > b.value:
			return 1
		}
		return 0
	})
	sc.deviations = deviations
	scale := 1.4826 * percentile(deviations, .5)
	for _, p := range targets {
		value := 0.0
		if node.spec.Operator == "robust-zscore" {
			if scale > 0 {
				value = (p.value - median) / scale
			}
		} else {
			limit := node.spec.Parameters["multiple"] * scale
			value = max(median-limit, min(median+limit, p.value))
		}
		result[p.pos] = numeric(value)
	}
}

// multiResidualCS: multi-residual / weighted-residual: least-squares residual against the extra input columns.
func multiResidualCS(node compiledNode, rc *roundColumns, points, targets []point, result []Numeric) {
	first := 1
	if node.spec.Operator == "weighted-residual" {
		first = 2
	}
	rowFor := func(pos int32) ([]float64, Validity, bool) {
		row := []float64{1}
		for _, id := range node.inputs[first:] {
			x := rc.cols[id][pos]
			if x.Validity != Valid {
				return nil, x.Validity, false
			}
			row = append(row, x.Value)
		}
		return row, Valid, true
	}
	var x [][]float64
	var y, weights []float64
	for _, p := range points {
		row, _, ok := rowFor(p.pos)
		if !ok {
			continue
		}
		weight := 1.0
		if first == 2 {
			w := rc.cols[node.inputs[1]][p.pos]
			if w.Validity != Valid || w.Value <= 0 {
				continue
			}
			weight = w.Value
		}
		x, y, weights = append(x, row), append(y, p.value), append(weights, weight)
	}
	coef, _, err := risk.LeastSquares(x, y, weights)
	for _, p := range targets {
		row, reason, ok := rowFor(p.pos)
		if !ok {
			result[p.pos] = Numeric{math.NaN(), reason}
			continue
		}
		if err != nil || len(x) < len(row) {
			result[p.pos] = Numeric{math.NaN(), Warmup}
			continue
		}
		fit := 0.0
		for i, value := range row {
			fit += coef[i] * value
		}
		result[p.pos] = numeric(p.value - fit)
	}
}

// groupCS: group-demean / group-zscore: standardize within the group keyed by the snapshot field.
func groupCS(node compiledNode, snapshot *Snapshot, points, targets []point, result []Numeric) {
	groups := make(map[string][]point)
	groupTargets := make(map[string][]point)
	keys := make(map[int32]string)
	for _, p := range targets {
		row, exists := snapshot.rows[StreamKey{p.sid, node.spec.Source, node.spec.SourceTimeFrame}]
		if !exists {
			result[p.pos] = missingNumeric
			continue
		}
		raw, exists := row.Series.Values[node.spec.GroupField]
		if !exists {
			result[p.pos] = missingNumeric
			continue
		}
		if raw == nil {
			result[p.pos] = Numeric{math.NaN(), Null}
			continue
		}
		key, err := fstore.ContentHash(raw)
		if err != nil {
			result[p.pos] = Numeric{math.NaN(), NotNumeric}
			continue
		}
		keys[p.sid] = key
		groupTargets[key] = append(groupTargets[key], p)
	}
	for _, p := range points {
		if key, ok := keys[p.sid]; ok {
			groups[key] = append(groups[key], p)
		}
	}
	for key, targets := range groupTargets {
		group := groups[key]
		if len(group) == 0 {
			for _, p := range targets {
				result[p.pos] = missingNumeric
			}
			continue
		}
		standardize(group, targets, result, node.spec.Operator == "group-zscore")
	}
}

// residualCS: residual: single-regressor OLS residual.
func residualCS(node compiledNode, rc *roundColumns, points, targets []point, result []Numeric) {
	xValues := rc.cols[node.inputs[1]]
	paired := make([]point, 0, len(points))
	meanX, meanY := 0.0, 0.0
	for _, p := range points {
		x := xValues[p.pos]
		if x.Validity != Valid {
			result[p.pos] = Numeric{math.NaN(), x.Validity}
			continue
		}
		paired = append(paired, p)
		meanX += x.Value
		meanY += p.value
	}
	if len(paired) < 2 {
		for _, p := range targets {
			status := Warmup
			if x := xValues[p.pos]; x.Validity != Valid {
				status = x.Validity
			}
			result[p.pos] = Numeric{math.NaN(), status}
		}
		return
	}
	meanX /= float64(len(paired))
	meanY /= float64(len(paired))
	variance, covariance := 0.0, 0.0
	for _, p := range paired {
		x := xValues[p.pos].Value - meanX
		variance += x * x
		covariance += x * (p.value - meanY)
	}
	beta := 0.0
	if variance != 0 {
		beta = covariance / variance
	}
	for _, p := range targets {
		x := xValues[p.pos]
		if x.Validity != Valid {
			result[p.pos] = Numeric{math.NaN(), x.Validity}
			continue
		}
		result[p.pos] = numeric(p.value - meanY - beta*(x.Value-meanX))
	}
}

func standardize(points, targets []point, result []Numeric, zscore bool) {
	mean := 0.0
	for _, p := range points {
		mean += p.value
	}
	mean /= float64(len(points))
	variance := 0.0
	for _, p := range points {
		difference := p.value - mean
		variance += difference * difference
	}
	deviation := math.Sqrt(variance / float64(len(points)))
	for _, p := range targets {
		value := p.value - mean
		if zscore {
			if deviation == 0 {
				value = 0
			} else {
				value /= deviation
			}
		}
		result[p.pos] = numeric(value)
	}
}

// rankWithin writes the 0-based ascending average rank (or its [0, 1] normalization) of every target among
// points, which must be sorted by value. Targets are sorted once (in place, so their order changes) and
// swept against points with two monotone cursors instead of two binary searches per target.
func rankWithin(points, targets []point, result []Numeric, pct bool) {
	slices.SortFunc(targets, func(a, b point) int {
		switch {
		case a.value < b.value:
			return -1
		case a.value > b.value:
			return 1
		}
		return 0
	})
	denom := float64(len(points) - 1)
	lower, upper := 0, 0
	for _, p := range targets {
		for lower < len(points) && points[lower].value < p.value {
			lower++
		}
		if upper < lower {
			upper = lower
		}
		for upper < len(points) && points[upper].value <= p.value {
			upper++
		}
		r := float64(lower+upper-1) / 2
		if pct {
			if len(points) == 1 {
				if p.value < points[0].value {
					r = 0
				} else if p.value > points[0].value {
					r = 1
				} else {
					r = 0.5
				}
			} else {
				r = max(0.0, min(1.0, r/denom))
			}
		}
		result[p.pos] = Numeric{r, Valid}
	}
}

// Record is a convenience for closed DataSeries inputs with explicit
// visibility. It does not assume every source is published at EndMS.
func Record(series orm.DataSeries, revision uint64, availableAt, ingestedAt int64, sourceVersion string) fstore.VersionRecord {
	return fstore.VersionRecord{Series: series, EventTime: series.EndMS, Revision: revision, AvailableAt: availableAt, IngestedAt: ingestedAt, SourceVersion: sourceVersion}
}
