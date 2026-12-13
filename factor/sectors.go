package factor

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"

	"github.com/banbox/banbot/data/sector"
	"github.com/banbox/banexg"
)

const MaxQuantileBuckets = 1000

// SectorCode declares a built-in per-asset numeric sector ID node derived from
// SnapshotSpec.SIDMap without requiring an external database source.
func SectorCode(timeframe string) *Node {
	n := node("sector-code", TS)
	n.Spec.TimeFrame = timeframe
	return n
}

// SectorDemean demeans input within each built-in crypto sector on the reference pool.
func SectorDemean(input *Node) *Node {
	return node("sector-demean", GROUP, input)
}

// SectorZScore standardizes input within each built-in crypto sector on the reference pool.
func SectorZScore(input *Node) *Node {
	return node("sector-zscore", GROUP, input)
}

// QuantileGroupDemean partitions valid cross-sectional assets at each timestamp into
// nBuckets (>= 2) deterministic rank-based quantile tiers of metric, and demeans x
// within each tier.
func QuantileGroupDemean(x, metric *Node, nBuckets int) *Node {
	n := node("quantile-group-demean", GROUP, x, metric)
	n.Spec.Parameters["buckets"] = float64(nBuckets)
	return n
}

// QuantileGroupZScore partitions valid cross-sectional assets at each timestamp into
// nBuckets (>= 2) deterministic rank-based quantile tiers of metric, and standardizes x
// (population z-score) within each tier.
func QuantileGroupZScore(x, metric *Node, nBuckets int) *Node {
	n := node("quantile-group-zscore", GROUP, x, metric)
	n.Spec.Parameters["buckets"] = float64(nBuckets)
	return n
}

// QuantileGroupRank computes the 0-based ascending average rank of x within each
// dynamic quantile tier of metric.
func QuantileGroupRank(x, metric *Node, nBuckets int) *Node {
	n := node("quantile-group-rank", GROUP, x, metric)
	n.Spec.Parameters["buckets"] = float64(nBuckets)
	return n
}

// QuantileGroupPctRank computes the normalized [0, 1] rank of x (0.5 when bucket size is 1)
// within each dynamic quantile tier of metric.
func QuantileGroupPctRank(x, metric *Node, nBuckets int) *Node {
	n := node("quantile-group-pct-rank", GROUP, x, metric)
	n.Spec.Parameters["buckets"] = float64(nBuckets)
	return n
}

func isSectorOrQuantileOperator(op string) bool {
	switch op {
	case "sector-code", "sector-demean", "sector-zscore", "sector-rank", "sector-pct-rank",
		"quantile-group-demean", "quantile-group-zscore", "quantile-group-rank", "quantile-group-pct-rank":
		return true
	}
	return false
}

func validateSectorOrQuantileNode(spec NodeSpec, count int) error {
	// GroupField names a membership sector scheme on the sector group operators; "" is the built-in classification.
	if spec.Source != "" || spec.Field != "" || (spec.GroupField != "" && sectorScheme(spec) == "") {
		return fmt.Errorf("factor: %s does not accept raw stream fields", spec.Operator)
	}
	switch spec.Operator {
	case "sector-code":
		if count != 0 {
			return errors.New("factor: sector-code takes no dependencies")
		}
		if len(spec.Parameters) != 0 {
			return errors.New("factor: sector-code does not accept scalar parameters")
		}
		return nil
	case "sector-demean", "sector-zscore", "sector-rank", "sector-pct-rank":
		if count != 1 {
			return fmt.Errorf("factor: %s requires one dependency", spec.Operator)
		}
		if len(spec.Parameters) != 0 {
			return fmt.Errorf("factor: %s does not accept scalar parameters", spec.Operator)
		}
		return nil
	case "quantile-group-demean", "quantile-group-zscore", "quantile-group-rank", "quantile-group-pct-rank":
		if count != 2 {
			return fmt.Errorf("factor: %s requires x and metric dependencies", spec.Operator)
		}
		buckets, ok := spec.Parameters["buckets"]
		if !ok || len(spec.Parameters) != 1 {
			return fmt.Errorf("factor: %s requires buckets parameter", spec.Operator)
		}
		if buckets < 2 || buckets > MaxQuantileBuckets || buckets != float64(int(buckets)) {
			return fmt.Errorf("factor: %s buckets must be an integer in [2,%d]", spec.Operator, MaxQuantileBuckets)
		}
		return nil
	default:
		return fmt.Errorf("factor: unregistered operator %s", spec.Operator)
	}
}

func evaluateSectorCode(snapshot *Snapshot, sid int32) Numeric {
	sym := snapshot.spec.SIDMap[sid]
	if sym == "" {
		return Numeric{math.NaN(), Missing}
	}
	if asset := snapshot.spec.Assets[sid]; asset != "" && asset != banexg.AssetCrypto {
		// the built-in dictionary classifies crypto bases only; a stock or future in "Other" would be a silent guess
		return Numeric{math.NaN(), Missing}
	}
	return Numeric{float64(sector.CryptoCode(sym)), Valid}
}

// evaluateSectorCS handles the sector-* cross-sectional operators and reports whether node was one of them.
func evaluateSectorCS(
	node compiledNode,
	snapshot *Snapshot,
	points []point,
	targets []point,
	result []Numeric,
	side *sideEval,
) bool {
	switch node.spec.Operator {
	case "sector-demean", "sector-zscore", "sector-rank", "sector-pct-rank":
		// The classification is the built-in dictionary or, for a membership scheme, the sector the instrument
		// belongs to as of the grid time; an instrument without one is left out and yields Missing.
		keyOf := sectorKeyFunc(node.spec, snapshot, side)
		groups := make(map[string][]point, 8)
		groupTargets := make(map[string][]point, 8)
		for _, p := range points {
			if key, ok := keyOf(p.sid); ok {
				groups[key] = append(groups[key], p)
			}
		}
		for _, p := range targets {
			key, ok := keyOf(p.sid)
			if !ok {
				result[p.pos] = missingNumeric
				continue
			}
			groupTargets[key] = append(groupTargets[key], p)
		}
		for key, gt := range groupTargets {
			grp := groups[key]
			if len(grp) == 0 {
				for _, p := range gt {
					result[p.pos] = missingNumeric
				}
				continue
			}
			switch node.spec.Operator {
			case "sector-demean":
				standardize(grp, gt, result, false)
			case "sector-zscore":
				standardize(grp, gt, result, true)
			default:
				rankWithin(grp, gt, result, node.spec.Operator == "sector-pct-rank")
			}
		}
		return true
	}
	return false
}

func evaluateQuantileGroupCS(node compiledNode, rc *roundColumns, result []Numeric) {
	xValues := rc.cols[node.inputs[0]]
	mValues := rc.cols[node.inputs[1]]
	nBuckets := int(node.spec.Parameters["buckets"])

	type xmPoint struct {
		sid int32
		pos int32
		x   float64
		m   float64
	}
	validTargets := make([]xmPoint, 0, len(rc.sids))
	for pos := range rc.sids {
		x, m := xValues[pos], mValues[pos]
		if x.Validity != Valid {
			result[pos] = Numeric{math.NaN(), x.Validity}
			continue
		}
		if m.Validity != Valid {
			result[pos] = Numeric{math.NaN(), m.Validity}
			continue
		}
		validTargets = append(validTargets, xmPoint{rc.sids[pos], int32(pos), x.Value, m.Value})
	}

	refItems := make([]xmPoint, 0, len(rc.refPos))
	refMetrics := make([]float64, 0, len(rc.refPos))
	for _, pos := range rc.refPos {
		x, m := xValues[pos], mValues[pos]
		if x.Validity == Valid && m.Validity == Valid {
			refItems = append(refItems, xmPoint{rc.sids[pos], pos, x.Value, m.Value})
			refMetrics = append(refMetrics, m.Value)
		}
	}
	if len(refItems) == 0 {
		for _, t := range validTargets {
			result[t.pos] = missingNumeric
		}
		return
	}

	slices.Sort(refMetrics)
	slices.SortFunc(refItems, func(a, b xmPoint) int {
		if a.x != b.x {
			if a.x < b.x {
				return -1
			}
			return 1
		}
		return int(a.sid) - int(b.sid)
	})

	bucketOf := func(m float64) int {
		lower := sort.Search(len(refMetrics), func(i int) bool { return refMetrics[i] >= m })
		upper := sort.Search(len(refMetrics), func(i int) bool { return refMetrics[i] > m })
		var r float64
		if lower == len(refMetrics) {
			r = float64(len(refMetrics) - 1)
		} else if upper == 0 {
			r = 0
		} else {
			r = float64(lower+upper-1) / 2.0
		}
		b := int(r * float64(nBuckets) / float64(len(refMetrics)))
		if b < 0 {
			b = 0
		} else if b >= nBuckets {
			b = nBuckets - 1
		}
		return b
	}

	bucketPoints := make([][]point, nBuckets)
	bucketTargets := make([][]point, nBuckets)
	for _, item := range refItems {
		b := bucketOf(item.m)
		bucketPoints[b] = append(bucketPoints[b], point{sid: item.sid, pos: item.pos, value: item.x})
	}
	for _, item := range validTargets {
		b := bucketOf(item.m)
		bucketTargets[b] = append(bucketTargets[b], point{sid: item.sid, pos: item.pos, value: item.x})
	}

	for b := 0; b < nBuckets; b++ {
		gt := bucketTargets[b]
		if len(gt) == 0 {
			continue
		}
		pts := bucketPoints[b]
		if len(pts) == 0 {
			for _, p := range gt {
				result[p.pos] = missingNumeric
			}
			continue
		}
		switch node.spec.Operator {
		case "quantile-group-demean":
			standardize(pts, gt, result, false)
		case "quantile-group-zscore":
			standardize(pts, gt, result, true)
		case "quantile-group-rank", "quantile-group-pct-rank":
			rankWithin(pts, gt, result, node.spec.Operator == "quantile-group-pct-rank")
		}
	}
}
