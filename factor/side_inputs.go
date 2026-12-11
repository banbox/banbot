package factor

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"

	"github.com/banbox/banbot/orm"
)

var nan = math.NaN()

// Stale marks a value that exists but is older than the node allows: a fundamentals report past its staleness
// limit, or an as-of observation rejected by Fresh. Like every non-Valid state it is excluded from
// cross-sectional statistics.
const Stale Validity = "stale"

// SideInputs are the point-in-time inputs a plan reads next to its snapshot streams. They are attached to a
// Session (SetSideInputs) or passed to BatchWith; a plan that needs one that is absent fails to evaluate.
type SideInputs struct {
	// Fin supplies fundamentals timelines for Fin leaves.
	Fin FinSource
	// Membership supplies as-of group membership for Member leaves and sector schemes.
	Membership MembershipSource
}

// Identity names the inputs for computation sharing inside one process.
func (s SideInputs) Identity() string {
	id := ""
	if s.Fin != nil {
		id = "fin=" + s.Fin.FinSourceIdentity()
	}
	if s.Membership != nil {
		id += fmt.Sprintf(";membership=%p", s.Membership)
	}
	return id
}

// planSideMeta indexes the nodes of a plan that read side inputs.
type planSideMeta struct {
	finSlots       []finSlotMeta
	finNodes       []*finNodeMeta // by node index, nil for other nodes
	needFin        bool
	needMembership bool
}

func isSideLeafOperator(op string) bool {
	return op == opFinField || op == opMember
}

// compileSideMeta runs at the end of Compile. Side leaves are sampled on the decision grid only.
func compileSideMeta(p *Plan) (*planSideMeta, error) {
	meta := &planSideMeta{finNodes: make([]*finNodeMeta, len(p.nodes))}
	slots := make(map[string]int)
	fields := make(map[string]map[string]bool)
	for i, node := range p.nodes {
		op := node.spec.Operator
		scheme := sectorScheme(node.spec)
		if !isSideLeafOperator(op) && op != opStaleFlag && op != opFresh && scheme == "" {
			continue
		}
		if node.spec.TimeFrame != p.timeframe {
			return nil, fmt.Errorf("factor: %s is sampled on the decision grid and cannot be used inside a sub-timeframe scope", op)
		}
		if op == opMember || scheme != "" {
			meta.needMembership = true
		}
		if op != opFinField {
			continue
		}
		meta.needFin = true
		statement, period, _ := orm.ParseFinSource(node.spec.Source)
		slot, exists := slots[node.spec.Source]
		if !exists {
			slot = len(meta.finSlots)
			slots[node.spec.Source] = slot
			meta.finSlots = append(meta.finSlots, finSlotMeta{source: node.spec.Source, statement: statement, period: period})
			fields[node.spec.Source] = make(map[string]bool)
		}
		ref, _ := orm.ParseFinFieldRef(node.spec.Field)
		nm := &finNodeMeta{slot: slot, col: -1, view: ref.View, meta: finMetaOf(ref.Name), maxAge: node.spec.MaxAge}
		if nm.meta == finMetaNone {
			fields[node.spec.Source][ref.Name] = true
		}
		s := &meta.finSlots[slot]
		if node.spec.MaxAge == 0 {
			s.unlimited = true
		}
		s.maxAge = max(s.maxAge, node.spec.MaxAge)
		meta.finNodes[i] = nm
	}
	if !meta.needFin && !meta.needMembership {
		return nil, nil
	}
	// Slots are ordered by source so FinInputs and per-asset state do not depend on node order.
	order := make([]int, len(meta.finSlots))
	for i := range order {
		order[i] = i
	}
	sort.Slice(order, func(a, b int) bool { return meta.finSlots[order[a]].source < meta.finSlots[order[b]].source })
	remap := make([]int, len(order))
	sorted := make([]finSlotMeta, len(order))
	for newIdx, oldIdx := range order {
		remap[oldIdx] = newIdx
		s := meta.finSlots[oldIdx]
		for name := range fields[s.source] {
			s.fields = append(s.fields, name)
		}
		sort.Strings(s.fields)
		if s.unlimited {
			s.maxAge = 0
		}
		sorted[newIdx] = s
	}
	meta.finSlots = sorted
	for i, nm := range meta.finNodes {
		if nm == nil {
			continue
		}
		nm.slot = remap[nm.slot]
		if nm.meta == finMetaNone {
			ref, _ := orm.ParseFinFieldRef(p.nodes[i].spec.Field)
			nm.col, _ = slices.BinarySearch(meta.finSlots[nm.slot].fields, ref.Name)
		}
	}
	return meta, nil
}

// validateSideNode validates the operators that read side inputs or flag staleness.
func validateSideNode(spec NodeSpec, count int) (bool, error) {
	switch spec.Operator {
	case opFinField:
		return true, validateFinNode(spec, count)
	case opMember:
		if count != 0 || spec.GroupField == "" || spec.Source != "" || spec.Field != "" || len(spec.Parameters) != 0 {
			return true, errors.New("factor: member requires a group id and no dependencies")
		}
		return true, nil
	case opStaleFlag:
		if count != 0 || spec.Source == "" || spec.Field != "" || len(spec.Parameters) != 0 {
			return true, errors.New("factor: stale-flag requires a source stream and no dependencies")
		}
		return true, nil
	case opFresh:
		if count != 2 || len(spec.Parameters) != 0 {
			return true, errors.New("factor: fresh requires a value and a staleness flag")
		}
		return true, nil
	}
	return false, nil
}

// sideEval is the side-input view of one evaluation (one Session.evaluate or one Batch).
type sideEval struct {
	membership MembershipSource
}

func (e *sideEval) members() MembershipSource {
	if e == nil {
		return nil
	}
	return e.membership
}

// sessionSide is the side-input state a Session carries between grids.
type sessionSide struct {
	inputs SideInputs
	set    *FinSet // the set the cursors are bound to
	assets map[int32]*finAssetState
}

// SetSideInputs attaches the point-in-time side inputs of the plan. It may be called again to replace them
// (cursors re-seek on the next evaluation); values at grids already evaluated are not recomputed.
func (s *Session) SetSideInputs(inputs SideInputs) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.side.inputs = inputs
}

// SideInputs returns the inputs attached to the session.
func (s *Session) SideInputs() SideInputs {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.side.inputs
}

func (p *Plan) checkSideInputs(inputs SideInputs) (*FinSet, error) {
	meta := p.side
	if meta == nil {
		return nil, nil
	}
	if meta.needMembership && inputs.Membership == nil {
		return nil, errors.New("factor: plan reads group membership but no membership input is attached")
	}
	if !meta.needFin {
		return nil, nil
	}
	if inputs.Fin == nil {
		return nil, errors.New("factor: plan reads fundamentals but no fundamentals input is attached")
	}
	set := inputs.Fin.FinSet()
	if set == nil {
		return nil, errors.New("factor: fundamentals input has no timelines loaded")
	}
	return set, nil
}

// begin positions every active instrument's cursors at the grid: one comparison per view while nothing new was
// published, no allocation once an instrument is bound.
func (ss *sessionSide) begin(p *Plan, active []int32, gridMS int64) (*sideEval, error) {
	if p.side == nil {
		return nil, nil
	}
	set, err := p.checkSideInputs(ss.inputs)
	if err != nil {
		return nil, err
	}
	eval := &sideEval{membership: ss.inputs.Membership}
	if !p.side.needFin {
		return eval, nil
	}
	if ss.set != set {
		// A new set was published: bind every instrument again at the current grid.
		ss.set = set
		ss.assets = make(map[int32]*finAssetState, len(active))
	}
	if len(ss.assets) > len(active) {
		for sid := range ss.assets {
			if _, ok := slices.BinarySearch(active, sid); !ok {
				delete(ss.assets, sid)
			}
		}
	}
	for _, sid := range active {
		if st := ss.assets[sid]; st != nil {
			st.advance(gridMS)
		} else {
			ss.assets[sid] = newFinAssetState(p.side, set, sid, gridMS)
		}
	}
	return eval, nil
}

func (ss *sessionSide) fork() sessionSide {
	out := sessionSide{inputs: ss.inputs, set: ss.set}
	if ss.assets != nil {
		out.assets = make(map[int32]*finAssetState, len(ss.assets))
		for sid, st := range ss.assets {
			out.assets[sid] = st.clone()
		}
	}
	return out
}

// evaluateSideTS evaluates the leaves that do not read snapshot fields.
func (s *Session) evaluateSideTS(index int, node compiledNode, sid int32, snapshot *Snapshot, columns []map[int32]Numeric) (Numeric, bool) {
	switch node.spec.Operator {
	case opFinField:
		return finValue(s.plan.side.finNodes[index], s.side.assets[sid], snapshot.spec.GridTime), true
	case opMember:
		return memberValue(s.side.inputs.Membership, node.spec.GroupField, sid, snapshot.spec.GridTime), true
	case opStaleFlag:
		return staleFlagValue(node.spec, snapshot, sid), true
	case opFresh:
		return freshValue(columns[node.inputs[0]][sid], columns[node.inputs[1]][sid]), true
	}
	return Numeric{}, false
}

// evaluateBatchSideSpan is the whole-history counterpart of evaluateSideTS for one instrument span.
func (p *Plan) evaluateBatchSideSpan(node compiledNode, sp sidSpan, snapshots []*Snapshot, columns [][]map[int32]Numeric, index int, set *FinSet, inputs SideInputs) bool {
	sid := sp.sid
	switch node.spec.Operator {
	case opFinField:
		// The span starts with a seek, so a re-entering instrument does not see a cursor from its last span.
		st := newFinAssetState(p.side, set, sid, snapshots[sp.start].spec.GridTime)
		meta := p.side.finNodes[index]
		for t := sp.start; t < sp.end; t++ {
			grid := snapshots[t].spec.GridTime
			st.cur[meta.slot].Advance(grid)
			columns[index][t][sid] = finValue(meta, st, grid)
		}
	case opMember:
		for t := sp.start; t < sp.end; t++ {
			columns[index][t][sid] = memberValue(inputs.Membership, node.spec.GroupField, sid, snapshots[t].spec.GridTime)
		}
	case opStaleFlag:
		for t := sp.start; t < sp.end; t++ {
			columns[index][t][sid] = staleFlagValue(node.spec, snapshots[t], sid)
		}
	case opFresh:
		for t := sp.start; t < sp.end; t++ {
			columns[index][t][sid] = freshValue(columns[node.inputs[0]][t][sid], columns[node.inputs[1]][t][sid])
		}
	default:
		return false
	}
	return true
}
