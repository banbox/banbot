package factor

import (
	"math"
	"slices"
)

// roundColumns holds one evaluation round's per-node columns as dense Numeric
// slices indexed by the position of the SID in sids (the sorted active set).
// The slab is owned by the evaluator and reused across rounds; nothing in it
// outlives the round (Frames materialize maps at the boundary).
type roundColumns struct {
	sids   []int32
	cols   [][]Numeric
	slab   []Numeric
	refPos []int32 // positions of Universe.Reference inside sids
}

// reset prepares the columns for nodes nodes over the sorted active sids, backed by the reused slab.
func (rc *roundColumns) reset(nodes int, sids []int32, reference []int32) {
	n := len(sids)
	if need := nodes * n; cap(rc.slab) < need {
		rc.slab = make([]Numeric, need)
	} else {
		rc.slab = rc.slab[:need]
		clear(rc.slab)
	}
	rc.bind(nodes, sids, reference)
}

// bind prepares empty column slots over the sorted active sids; callers attach externally owned columns
// (Batch node slabs) to rc.cols before running a cross-sectional operator on them.
func (rc *roundColumns) bind(nodes int, sids []int32, reference []int32) {
	rc.sids = sids
	if cap(rc.cols) < nodes {
		rc.cols = make([][]Numeric, nodes)
	} else {
		rc.cols = rc.cols[:nodes]
		clear(rc.cols)
	}
	rc.refPos = rc.refPos[:0]
	for _, sid := range reference {
		if pos, ok := slices.BinarySearch(sids, sid); ok {
			rc.refPos = append(rc.refPos, int32(pos))
		}
	}
}

// alloc returns node's column: the externally bound one, else its region of the round slab.
func (rc *roundColumns) alloc(node int) []Numeric {
	if col := rc.cols[node]; col != nil {
		return col // bound externally (Batch)
	}
	n := len(rc.sids)
	col := rc.slab[node*n : (node+1)*n : (node+1)*n]
	rc.cols[node] = col
	return col
}

func (rc *roundColumns) pos(sid int32) (int, bool) { return slices.BinarySearch(rc.sids, sid) }

// at returns node's value for sid; the zero Numeric when sid is not active.
func (rc *roundColumns) at(node int, sid int32) Numeric {
	if pos, ok := rc.pos(sid); ok {
		return rc.cols[node][pos]
	}
	return Numeric{}
}

// materialize copies a column into the exported map form.
func (rc *roundColumns) materialize(node int) map[int32]Numeric {
	col := rc.cols[node]
	out := make(map[int32]Numeric, len(col))
	for pos, sid := range rc.sids {
		out[sid] = col[pos]
	}
	return out
}

var missingNumeric = Numeric{math.NaN(), Missing}

// opScratch is reusable per-evaluator storage for cross-sectional operators.
type opScratch struct {
	points, targets, deviations []point
}
