package fcore

import (
	"errors"
	"fmt"
	"slices"
	"sort"

	fstore "github.com/banbox/banbot/factor/store"
)

type sidSpan struct {
	sid   int32
	start int
	end   int
}

// Batch computes one explicitly bounded history from its known starting point
// across topological stages (StageTS per-asset contiguous spans via tav and
// StageCS cross-sectional barriers across the PIT universe at each step).
// For arbitrary time chunks with an EMA continuing from earlier history, reuse
// Session instead of reseeding EMA. Snapshot input archives and returned panels
// are caller-owned, never cached.
func (p *Plan) Batch(snapshots []*Snapshot, maxRows int) ([]Frame, error) {
	return p.BatchWith(snapshots, maxRows, SideInputs{})
}

// BatchWith is Batch for a plan that reads side inputs (fundamentals, group membership): every instrument's
// fundamentals cursor sweeps the grid times of its active span once.
func (p *Plan) BatchWith(snapshots []*Snapshot, maxRows int, inputs SideInputs) ([]Frame, error) {
	if maxRows <= 0 || len(snapshots) > maxRows {
		return nil, errors.New("factor: batch requires explicit row bound")
	}
	if len(snapshots) == 0 {
		return nil, nil
	}
	finSet, err := p.checkSideInputs(inputs)
	if err != nil {
		return nil, err
	}
	sideView := &sideEval{membership: inputs.Membership}
	for _, node := range p.nodes {
		if !node.spec.Batch {
			return nil, fmt.Errorf("factor: operator %s has no batch capability", node.spec.Operator)
		}
		if err := validateNode(node.spec, len(node.inputs), node.evaluate != nil); err != nil {
			return nil, err
		}
	}
	activeAt, dynamic, err := p.validateBatchSnapshots(snapshots)
	if err != nil {
		return nil, err
	}

	spans := buildActiveSIDSpans(activeAt, dynamic)
	grid := newBatchGrid(activeAt, len(p.nodes))
	consumers := make([]int, len(p.nodes))
	for _, node := range p.nodes {
		for _, input := range node.inputs {
			consumers[input]++
		}
	}
	outputsByNode := make([][]string, len(p.nodes))
	for _, name := range p.Outputs() {
		index := p.outputs[name]
		outputsByNode[index] = append(outputsByNode[index], name)
	}
	frames := make([]Frame, len(snapshots))
	for t, snapshot := range snapshots {
		frames[t] = Frame{
			SnapshotID:   snapshot.id,
			PlanHash:     p.hash,
			GridTime:     snapshot.spec.GridTime,
			DecisionTime: snapshot.spec.DecisionTime,
			Values:       make(map[string]map[int32]Numeric, len(p.outputs)),
		}
	}

	var scratch spanScratch
	var rc roundColumns
	var cs opScratch
	for _, stage := range p.stages {
		for _, index := range stage.nodes {
			grid.cols[index] = make([]Numeric, grid.total)
		}
		if err := p.runBatchStage(stage, &batchRun{snapshots: snapshots, activeAt: activeAt, spans: spans, grid: grid, finSet: finSet, inputs: inputs, sideView: sideView, scratch: &scratch, rc: &rc, cs: &cs}); err != nil {
			return nil, err
		}
		for _, index := range stage.nodes {
			for _, name := range outputsByNode[index] {
				for t := range snapshots {
					frames[t].Values[name] = grid.materialize(index, t, activeAt[t])
				}
			}
			for _, dep := range p.nodes[index].inputs {
				consumers[dep]--
				if consumers[dep] == 0 {
					grid.cols[dep] = nil
				}
			}
			if consumers[index] == 0 {
				grid.cols[index] = nil
			}
		}
	}
	return frames, nil
}

// validateBatchSnapshots applies the Session contract to a whole batch and returns the active SIDs per grid
// time and whether the universe changed between times.
func (p *Plan) validateBatchSnapshots(snapshots []*Snapshot) (activeAt [][]int32, dynamic bool, err error) {
	// Validate the same immutable context, time monotonicity, versioned universe,
	// and active SID symbol continuity contract as incremental Session.
	identity := ""
	lastTime := int64(0)
	lastGrid := int64(0)
	universeHash := ""
	universeVersion := ""
	activeAt = make([][]int32, len(snapshots))
	for t, snapshot := range snapshots {
		current, err := p.snapshotIdentity(snapshot)
		if err != nil {
			return nil, false, err
		}
		if identity != "" && identity != current {
			return nil, false, errors.New("factor: batch context identity changed")
		}
		if snapshot.spec.DecisionTime <= lastTime || snapshot.spec.GridTime <= lastGrid {
			return nil, false, errors.New("factor: batch times must strictly increase")
		}
		currentUniverse, err := fstore.ContentHash(snapshot.spec.Universe)
		if err != nil {
			return nil, false, err
		}
		if universeHash != "" && universeHash != currentUniverse {
			if universeVersion == snapshot.spec.Universe.Version {
				return nil, false, errors.New("factor: universe changed without a new version")
			}
			dynamic = true
		}
		identity = current
		lastTime = snapshot.spec.DecisionTime
		lastGrid = snapshot.spec.GridTime
		universeHash = currentUniverse
		universeVersion = snapshot.spec.Universe.Version
		activeAt[t] = ActiveFactorSIDs(snapshot.spec)
		if t > 0 {
			for _, sid := range activeAt[t] {
				if _, stillActive := slices.BinarySearch(activeAt[t-1], sid); stillActive {
					if snapshots[t-1].spec.SIDMap[sid] != snapshot.spec.SIDMap[sid] {
						return nil, false, fmt.Errorf("factor: SID %d identity changed", sid)
					}
				}
			}
		}
	}
	return activeAt, dynamic, nil
}

// batchRun carries the per-call state shared by every stage of one BatchWith.
type batchRun struct {
	snapshots []*Snapshot
	activeAt  [][]int32
	spans     []sidSpan
	grid      *batchGrid
	finSet    *FinSet
	inputs    SideInputs
	sideView  *sideEval
	scratch   *spanScratch
	rc        *roundColumns
	cs        *opScratch
}

// runBatchStage evaluates the stage's nodes over the whole grid: per-asset spans for StageTS, per-time
// cross-sections otherwise.
func (p *Plan) runBatchStage(stage planStage, r *batchRun) error {
	if stage.kind == StageTS {
		for _, sp := range r.spans {
			span := r.scratch.begin(r.grid, sp, r.snapshots)
			for _, index := range stage.nodes {
				if err := p.evaluateBatchSpanNode(span, p.nodes[index], index, r.finSet, r.inputs); err != nil {
					return err
				}
			}
		}
		return nil
	}
	for t, snapshot := range r.snapshots {
		r.rc.bind(len(p.nodes), r.activeAt[t], snapshot.spec.Universe.Reference)
		for _, index := range stage.nodes {
			node := p.nodes[index]
			for _, dep := range node.inputs {
				r.rc.cols[dep] = r.grid.view(dep, t)
			}
			r.rc.cols[index] = r.grid.view(index, t)
			crossSection(node, index, snapshot, r.rc, r.sideView, r.cs)
		}
	}
	return nil
}

// batchGrid holds Batch's per-node dense columns. Each node owns one slab; time t occupies
// slab[off[t]:off[t+1]], indexed by the position of the SID in that time's sorted active set, exactly the
// layout Session uses per round.
type batchGrid struct {
	active [][]int32
	off    []int
	total  int
	cols   [][]Numeric
}

func newBatchGrid(activeAt [][]int32, nodes int) *batchGrid {
	g := &batchGrid{active: activeAt, off: make([]int, len(activeAt)+1), cols: make([][]Numeric, nodes)}
	for t, sids := range activeAt {
		g.off[t+1] = g.off[t] + len(sids)
	}
	g.total = g.off[len(activeAt)]
	return g
}

func (g *batchGrid) view(node, t int) []Numeric { return g.cols[node][g.off[t]:g.off[t+1]:g.off[t+1]] }

// materialize converts one time's column to the exported map form.
func (g *batchGrid) materialize(node, t int, sids []int32) map[int32]Numeric {
	col := g.view(node, t)
	out := make(map[int32]Numeric, len(col))
	for pos, sid := range sids {
		out[sid] = col[pos]
	}
	return out
}

func buildActiveSIDSpans(activeAt [][]int32, dynamic bool) []sidSpan {
	if !dynamic {
		spans := make([]sidSpan, len(activeAt[0]))
		for i, sid := range activeAt[0] {
			spans[i] = sidSpan{sid: sid, start: 0, end: len(activeAt)}
		}
		return spans
	}
	openStart := make(map[int32]int, len(activeAt[0]))
	var spans []sidSpan
	for t, sids := range activeAt {
		for sid, start := range openStart {
			if _, present := slices.BinarySearch(sids, sid); !present {
				spans = append(spans, sidSpan{sid: sid, start: start, end: t})
				delete(openStart, sid)
			}
		}
		for _, sid := range sids {
			if _, exists := openStart[sid]; !exists {
				openStart[sid] = t
			}
		}
	}
	for sid, start := range openStart {
		spans = append(spans, sidSpan{sid: sid, start: start, end: len(activeAt)})
	}
	sort.Slice(spans, func(i, j int) bool {
		if spans[i].sid != spans[j].sid {
			return spans[i].sid < spans[j].sid
		}
		return spans[i].start < spans[j].start
	})
	return spans
}
