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

// reset prepares the columns for nodes nodes over the sorted active sids.
func (rc *roundColumns) reset(nodes int, sids []int32, reference []int32) {
	rc.sids = sids
	n := len(sids)
	if need := nodes * n; cap(rc.slab) < need {
		rc.slab = make([]Numeric, need)
	} else {
		rc.slab = rc.slab[:need]
		clear(rc.slab)
	}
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

// alloc binds node's column to its slab region and returns it.
func (rc *roundColumns) alloc(node int) []Numeric {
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

// batchCS adapts the dense cross-sectional operators to Batch's per-time map columns. Its buffers are
// reused across times and nodes of one Batch call.
type batchCS struct {
	rc     roundColumns
	cs     opScratch
	inputs []int
}

// run evaluates one CS node at one snapshot; deps are the map columns of that time.
func (b *batchCS) run(node compiledNode, snapshot *Snapshot, deps []map[int32]Numeric, side *sideEval) map[int32]Numeric {
	sids := activeFactorSIDs(snapshot.spec)
	k := len(node.inputs)
	b.rc.reset(k+1, sids, snapshot.spec.Universe.Reference)
	b.inputs = b.inputs[:0]
	for i, dep := range node.inputs {
		col := b.rc.alloc(i)
		for pos, sid := range sids {
			if v, ok := deps[dep][sid]; ok {
				col[pos] = v
			} else {
				col[pos] = missingNumeric
			}
		}
		b.inputs = append(b.inputs, i)
	}
	node.inputs = b.inputs
	crossSection(node, k, snapshot, &b.rc, side, &b.cs)
	return b.rc.materialize(k)
}
