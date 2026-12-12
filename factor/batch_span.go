package factor

import (
	"fmt"
	"math"
	"slices"

	ta "github.com/banbox/banta"
)

// spanScratch carries the reusable buffers of the per-instrument span evaluation of Batch.
type spanScratch struct {
	pos  []int32
	in   [][]Numeric
	out  []Numeric
	span batchSpan
}

// batchSpan is one instrument's contiguous active interval: the position of the SID in each time's active set,
// the snapshots, and gather/scatter access to the dense node columns.
type batchSpan struct {
	grid *batchGrid
	sid  int32
	from int
	pos  []int32
	snap []*Snapshot
	sc   *spanScratch
}

func (sc *spanScratch) begin(grid *batchGrid, sp sidSpan, snapshots []*Snapshot) *batchSpan {
	n := sp.end - sp.start
	sc.pos = slices.Grow(sc.pos[:0], n)[:n]
	for i := range sc.pos {
		pos, _ := slices.BinarySearch(grid.active[sp.start+i], sp.sid)
		sc.pos[i] = int32(pos)
	}
	sc.span = batchSpan{grid: grid, sid: sp.sid, from: sp.start, pos: sc.pos, snap: snapshots[sp.start:sp.end], sc: sc}
	return &sc.span
}

func (b *batchSpan) gather(node int, dst []Numeric) {
	col, off := b.grid.cols[node], b.grid.off
	for i := range dst {
		dst[i] = col[off[b.from+i]+int(b.pos[i])]
	}
}

func (b *batchSpan) scatter(node int, src []Numeric) {
	col, off := b.grid.cols[node], b.grid.off
	for i, v := range src {
		col[off[b.from+i]+int(b.pos[i])] = v
	}
}

// inputs gathers the dependency columns of node over the span.
func (b *batchSpan) inputs(node compiledNode) [][]Numeric {
	sc, n := b.sc, len(b.pos)
	for len(sc.in) < len(node.inputs) {
		sc.in = append(sc.in, nil)
	}
	in := sc.in[:len(node.inputs)]
	for i, dep := range node.inputs {
		in[i] = slices.Grow(in[i][:0], n)[:n]
		b.gather(dep, in[i])
	}
	return in
}

func (b *batchSpan) output() []Numeric {
	b.sc.out = slices.Grow(b.sc.out[:0], len(b.pos))[:len(b.pos)]
	return b.sc.out
}

// evaluateBatchSpanNode evaluates one TS node over one instrument span into the node's dense column.
func (p *Plan) evaluateBatchSpanNode(b *batchSpan, node compiledNode, index int, finSet *FinSet, inputs SideInputs) error {
	in := b.inputs(node)
	out := b.output()
	switch {
	case node.kind.isSide():
		p.evaluateBatchSide(b, node, index, in, out, finSet, inputs)
	case p.isSubTFNode(index):
		if err := p.evaluateBatchSubTF(b, node, index, in, out); err != nil {
			return err
		}
	case node.kind == kindAsOf:
		streams := p.subMeta.asofStreams[index]
		for i := range out {
			val := in[0][i]
			if node.spec.MaxAge > 0 && !asofStreamsFresh(streams, b.sid, b.snap[i], b.snap[i].spec.GridTime, node.spec.MaxAge) {
				val = Numeric{math.NaN(), Missing}
			}
			out[i] = val
		}
	default:
		if err := evaluateBatchSpanCore(node, b.sid, b.snap, in, out); err != nil {
			return err
		}
	}
	b.scatter(index, out)
	return nil
}

// evaluateBatchSide is the whole-history counterpart of evaluateSideTS for one instrument span.
func (p *Plan) evaluateBatchSide(b *batchSpan, node compiledNode, index int, in [][]Numeric, out []Numeric, set *FinSet, inputs SideInputs) {
	sid := b.sid
	switch node.kind {
	case kindFinField:
		// The span starts with a seek, so a re-entering instrument does not see a cursor from its last span.
		st := newFinAssetState(p.side, set, sid, b.snap[0].spec.GridTime)
		meta := p.side.finNodes[index]
		for i, snap := range b.snap {
			grid := snap.spec.GridTime
			st.cur[meta.slot].Advance(grid)
			out[i] = finValue(meta, st, grid)
		}
	case kindMember:
		for i, snap := range b.snap {
			out[i] = memberValue(inputs.Membership, node.spec.GroupField, sid, snap.spec.GridTime)
		}
	case kindStaleFlag:
		for i, snap := range b.snap {
			out[i] = staleFlagValue(node.spec, snap, sid)
		}
	default: // kindFresh
		for i := range out {
			out[i] = freshValue(in[0][i], in[1][i])
		}
	}
}

// evaluateBatchSubTF evaluates a sub-timeframe-scoped node once per closed bar and forward-fills it onto the grid.
func (p *Plan) evaluateBatchSubTF(b *batchSpan, node compiledNode, index int, in [][]Numeric, out []Numeric) error {
	scopeIdx := p.subMeta.nodeScope[index]
	sc := p.subMeta.scopes[scopeIdx]
	sid := b.sid
	spanLen := len(out)

	var stepOffsets []int
	var stepBarTimes []int64
	barIndexAtOffset := make([]int, spanLen)
	var lastBarTime int64
	for offset := 0; offset < spanLen; offset++ {
		barTime, ok := resolveScopeBarTime(sc, sid, b.snap[offset], lastBarTime)
		if !ok {
			barIndexAtOffset[offset] = -1
			continue
		}
		if barTime > lastBarTime {
			stepOffsets = append(stepOffsets, offset)
			stepBarTimes = append(stepBarTimes, barTime)
			lastBarTime = barTime
		}
		barIndexAtOffset[offset] = len(stepOffsets) - 1
	}
	missing := Numeric{math.NaN(), Missing}
	kLen := len(stepOffsets)
	if kLen == 0 {
		for i := range out {
			out[i] = missing
		}
		return nil
	}
	// Compress snapshots and upstream columns to the closed-bar steps so the core runs once per bar.
	compressed := make([]Numeric, kLen)
	if node.kind == kindAsOf {
		for k, offset := range stepOffsets {
			val := in[0][offset]
			if node.spec.MaxAge > 0 && !asofStreamsFresh(p.subMeta.asofStreams[index], sid, b.snap[offset], stepBarTimes[k], node.spec.MaxAge) {
				val = missing
			}
			compressed[k] = val
		}
	} else {
		compSnapshots := make([]*Snapshot, kLen)
		compIn := make([][]Numeric, len(in))
		for i := range compIn {
			compIn[i] = make([]Numeric, kLen)
		}
		for k, offset := range stepOffsets {
			compSnapshots[k] = b.snap[offset]
			for i := range in {
				compIn[i][k] = in[i][offset]
			}
		}
		if err := evaluateBatchSpanCore(node, sid, compSnapshots, compIn, compressed); err != nil {
			return err
		}
	}
	for offset := range out {
		if k := barIndexAtOffset[offset]; k < 0 {
			out[offset] = missing
		} else {
			out[offset] = compressed[k]
		}
	}
	return nil
}

// evaluateBatchSpanCore computes a TS node over one instrument's contiguous grid times from its gathered
// dependency columns: leaves read the snapshots, pointwise nodes map rows, indicators and window operators run
// their vectorized Batch kernel, or replay the shared Step kernel when the operator has none.
func evaluateBatchSpanCore(node compiledNode, sid int32, snaps []*Snapshot, in [][]Numeric, out []Numeric) error {
	switch node.kind {
	case kindField:
		for i, snap := range snaps {
			out[i] = snap.Numeric(sid, node.spec.Source, node.spec.SourceTimeFrame, node.spec.Field)
		}
	case kindRefField:
		for i, snap := range snaps {
			out[i] = snap.RefNumeric(node.spec.RefSymbol, node.spec.Source, node.spec.SourceTimeFrame, node.spec.Field)
		}
	case kindSectorCode:
		for i, snap := range snaps {
			out[i] = evaluateSectorCode(snap, sid)
		}
	case kindCustom, kindBound:
		row := make([]Numeric, len(in))
		for i := range out {
			for k := range in {
				row[k] = in[k][i]
			}
			if node.kind == kindCustom {
				out[i] = normalized(node.evaluate(row))
			} else {
				out[i] = node.bound(row)
			}
		}
	case kindTechnical, kindWindow:
		if node.batch == nil {
			replaySpan(node, snaps, in, out)
			return nil
		}
		if node.kind == kindTechnical {
			technicalSpan(node, in, out)
		} else {
			windowSpan(node, in, out)
		}
	default:
		return fmt.Errorf("factor: unregistered batch operator %s", node.spec.Operator)
	}
	return nil
}

// technicalSpan implements the skip-invalid policy of an indicator over a span: only complete valid input tuples
// are compacted into the vectorized kernel, then restored onto the logical grid.
func technicalSpan(node compiledNode, in [][]Numeric, out []Numeric) {
	n := len(out)
	compact := make([][]float64, len(in))
	indices := make([]int, 0, n)
	for i := 0; i < n; i++ {
		valid := true
		for k := range in {
			if in[k][i].Validity != Valid {
				valid = false
				break
			}
		}
		if valid {
			indices = append(indices, i)
			for k := range in {
				compact[k] = append(compact[k], in[k][i].Value)
			}
		}
	}
	if len(indices) == 0 {
		for k := range compact {
			compact[k] = []float64{}
		}
	}
	values := node.batch(compact)
	result := make([]float64, n)
	for i := range result {
		result[i] = math.NaN()
	}
	for k, index := range indices {
		result[index] = values[k]
	}
	for i := range out {
		value := numeric(result[i])
		if value.Validity != Valid && math.IsNaN(result[i]) {
			value.Validity = Warmup
		}
		for k := range in {
			if in[k][i].Validity != Valid {
				value = Numeric{math.NaN(), in[k][i].Validity}
				break
			}
		}
		out[i] = value
	}
}

// windowSpan runs a window operator's vectorized kernel over the span's raw input values.
func windowSpan(node compiledNode, in [][]Numeric, out []Numeric) {
	n := len(out)
	data := make([]float64, n)
	for i := range data {
		data[i] = in[0][i].Value
	}
	values := node.batch([][]float64{data})
	for i := range out {
		value := numeric(values[i])
		if value.Validity != Valid {
			value.Validity = Warmup
		}
		if node.propagate && in[0][i].Validity != Valid {
			value = Numeric{math.NaN(), in[0][i].Validity}
		}
		out[i] = value
	}
}

// replaySpan is the default Batch implementation of Step-only operators: it replays the incremental kernel
// over the span with the same per-asset state Session keeps, so Batch and Session agree by construction.
func replaySpan(node compiledNode, snaps []*Snapshot, in [][]Numeric, out []Numeric) {
	env := &ta.BarEnv{TimeFrame: node.spec.TimeFrame, Items: make(map[int]*ta.Series), MaxCache: max(node.spec.StateRetention, 2)}
	asset := &assetState{env: env, nodes: make([]*ta.Series, 1)}
	if node.kind == kindWindow {
		asset.nodes = make([]*ta.Series, node.inputs[0]+1)
		asset.nodes[node.inputs[0]] = env.NewSeries(nil)
	}
	row := make([]Numeric, len(in))
	for i := range out {
		grid := snaps[i].spec.GridTime
		env.TimeStart, env.TimeStop = grid-1, grid
		env.BarNum++
		for k := range in {
			row[k] = in[k][i]
		}
		if node.kind == kindWindow {
			appendNodeValue(asset.nodes[node.inputs[0]], row[0].Value)
			out[i] = evaluateWindow(0, node, asset, row[0])
		} else {
			out[i] = asset.evaluateTechnical(0, node, row)
		}
	}
}
