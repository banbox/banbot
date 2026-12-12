package factor

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"sync"

	ta "github.com/banbox/banta"
)

var ErrSnapshotIncomplete = errors.New("factor: snapshot barrier incomplete")

type Frame struct {
	GridTime     int64
	SnapshotID   string
	PlanHash     string
	DecisionTime int64
	Values       map[string]map[int32]Numeric
}

func cloneFrame(frame Frame) Frame {
	copy := frame
	copy.Values = make(map[string]map[int32]Numeric, len(frame.Values))
	for name, values := range frame.Values {
		copy.Values[name] = maps.Clone(values)
	}
	return copy
}

// CloneFrame isolates mutable consumers of a frozen computation result.
func CloneFrame(frame Frame) Frame { return cloneFrame(frame) }

type assetState struct {
	env   *ta.BarEnv
	nodes []*ta.Series
	// technical holds per-node indicator input series, indexed by node index and allocated lazily.
	technical [][]*ta.Series
}

func cloneTechnical(src [][]*ta.Series, env *ta.BarEnv) [][]*ta.Series {
	if src == nil {
		return nil
	}
	out := make([][]*ta.Series, len(src))
	for i, series := range src {
		if series == nil {
			continue
		}
		cloned := make([]*ta.Series, len(series))
		for j, input := range series {
			cloned[j] = env.Items[input.ID]
		}
		out[i] = cloned
	}
	return out
}

// Session is a computation owner, independent of trading accounts. One lock
// serializes updates; arbitrary consumers share copies of its frozen Frame.
// Revisions at already processed times require a fresh explicit replay session.
type Session struct {
	mu              sync.Mutex
	plan            *Plan
	contextHash     string
	universeHash    string
	universeVersion string
	revision        uint64
	assets          map[int32]*assetState
	subAssets       map[int32][]*subAssetScopeState
	latest          Frame
	lastGrid        int64
	warmSnapshot    string
	updates         []uint64 // per node index
	side            sessionSide
	// Round scratch, owned by the session and reused across evaluations (guarded by mu).
	rc    roundColumns
	cs    opScratch
	inBuf []Numeric
}

func NewSession(plan *Plan) (*Session, error) {
	if plan == nil {
		return nil, errors.New("factor: nil plan")
	}
	return &Session{plan: plan, assets: make(map[int32]*assetState), updates: make([]uint64, len(plan.nodes))}, nil
}

func (s *Session) Updates() map[string]uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]uint64)
	for i, n := range s.updates {
		if n > 0 {
			out[s.plan.nodes[i].id] = n
		}
	}
	return out
}
func (s *Session) RetainedValues() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	total := 0
	for _, asset := range s.assets {
		for _, series := range asset.env.Items {
			total += len(series.Data)
		}
	}
	total += s.retainedSubAssetValues()
	return total
}

func (s *Session) Evaluate(snapshot *Snapshot) (Frame, error) {
	return s.evaluate(snapshot, false)
}

// Warmup advances indicator state at historical logical grids using a frozen
// current visibility cutoff. It never publishes a Frame or resumes after live
// publication. Several warmup grids may share the same actual receipt time.
func (s *Session) Warmup(snapshot *Snapshot) error {
	_, err := s.evaluate(snapshot, true)
	return err
}

func (s *Session) evaluate(snapshot *Snapshot, warmup bool) (Frame, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if snapshot == nil || !snapshot.status.Ready {
		return Frame{}, ErrSnapshotIncomplete
	}
	if !warmup && snapshot.id == s.latest.SnapshotID {
		return cloneFrame(s.latest), nil
	}
	if warmup && s.latest.SnapshotID != "" {
		return Frame{}, errors.New("factor: warmup cannot follow live publication")
	}
	if warmup && snapshot.id == s.warmSnapshot {
		return Frame{}, nil
	}
	if (!warmup && s.latest.DecisionTime >= snapshot.spec.DecisionTime) || s.lastGrid >= snapshot.spec.GridTime {
		return Frame{}, errors.New("factor: old/conflicting frozen snapshot; replay in a new session")
	}
	contextHash, err := s.plan.snapshotIdentity(snapshot)
	if err != nil {
		return Frame{}, err
	}
	if s.contextHash != "" && s.contextHash != contextHash {
		return Frame{}, errors.New("factor: computation source/schema identity changed; new session required")
	}
	universeHash, err := contentHash(snapshot.spec.Universe)
	if err != nil {
		return Frame{}, err
	}
	if s.universeHash != "" && s.universeHash != universeHash && s.universeVersion == snapshot.spec.Universe.Version {
		return Frame{}, errors.New("factor: universe changed without a new version")
	}
	allSIDs := activeFactorSIDs(snapshot.spec)
	for _, sid := range allSIDs {
		if asset := s.assets[sid]; asset != nil && asset.env.Symbol != snapshot.spec.SIDMap[sid] {
			return Frame{}, fmt.Errorf("factor: SID %d identity changed", sid)
		}
	}
	sideView, err := s.side.begin(s.plan, allSIDs, snapshot.spec.GridTime)
	if err != nil {
		return Frame{}, err
	}
	for sid := range s.assets {
		if !slices.Contains(allSIDs, sid) {
			delete(s.assets, sid)
		}
	}
	for _, sid := range allSIDs {
		if s.assets[sid] == nil {
			env := &ta.BarEnv{Symbol: snapshot.spec.SIDMap[sid], TimeFrame: s.plan.timeframe, Items: make(map[int]*ta.Series), MaxCache: s.plan.retention}
			asset := &assetState{env: env, nodes: make([]*ta.Series, len(s.plan.nodes))}
			for i := range asset.nodes {
				if s.plan.nodeHistory[i] {
					asset.nodes[i] = env.NewSeries(nil)
				} else {
					// Reserve the ID for this node in the decision-grid environment.
					env.VNum++
				}
			}
			s.assets[sid] = asset
		}
		s.assets[sid].env.TimeStart = snapshot.spec.GridTime - 1
		s.assets[sid].env.TimeStop = snapshot.spec.GridTime
		s.assets[sid].env.BarNum++
	}
	s.syncSubAssets(allSIDs, snapshot.spec.SIDMap)
	rc := &s.rc
	rc.reset(len(s.plan.nodes), allSIDs, snapshot.spec.Universe.Reference)
	for _, stage := range s.plan.stages {
		if stage.kind == StageTS {
			for _, index := range stage.nodes {
				rc.alloc(index)
			}
			for pos, sid := range allSIDs {
				asset := s.assets[sid]
				for _, index := range stage.nodes {
					var value Numeric
					node := s.plan.nodes[index]
					switch {
					case s.plan.isSubTFNode(index):
						rc.cols[index][pos] = s.evaluateSubTFNode(index, sid, pos, snapshot, rc)
						continue
					case node.kind == kindAsOf:
						value = s.evaluateAsOfNode(index, node, sid, pos, snapshot, rc, snapshot.spec.GridTime)
					case node.kind.isSide():
						value = s.evaluateSideTS(index, node, sid, pos, snapshot, rc)
					default:
						value = s.evaluateTS(index, node, asset, sid, pos, snapshot, rc)
					}
					rc.cols[index][pos] = value
					if series := asset.nodes[index]; series != nil {
						appendNodeValue(series, value.Value)
					}
					s.updates[index]++
				}
			}
		} else {
			for _, index := range stage.nodes {
				node := s.plan.nodes[index]
				crossSection(node, index, snapshot, rc, sideView, &s.cs)
				isSubTF := s.plan.isSubTFNode(index)
				for pos, sid := range allSIDs {
					value := rc.cols[index][pos]
					if isSubTF {
						s.appendSubTFCS(index, sid, snapshot, value)
					} else if series := s.assets[sid].nodes[index]; series != nil {
						appendNodeValue(series, value.Value)
					}
				}
				s.updates[index]++
			}
		}
	}
	// BarEnv.TrimOverflow only cuts selected OHLC roots and Series.Cut does
	// not cut the primary column of multi-column series. Trim every registered
	// array explicitly, preserving banta More recursive/window state.
	for _, asset := range s.assets {
		for _, series := range asset.env.Items {
			if len(series.Data) > 2*s.plan.retention {
				series.Data = slices.Clone(series.Data[len(series.Data)-s.plan.retention:])
			}
		}
	}
	s.trimSubAssets()
	var frame Frame
	if !warmup {
		// Maps are materialized only at the Frame boundary; warmup publishes nothing.
		frame = Frame{SnapshotID: snapshot.id, PlanHash: s.plan.hash, GridTime: snapshot.spec.GridTime, DecisionTime: snapshot.spec.DecisionTime, Values: make(map[string]map[int32]Numeric, len(s.plan.outputs))}
		for name, index := range s.plan.outputs {
			frame.Values[name] = rc.materialize(index)
		}
	}
	s.contextHash = contextHash
	s.universeHash = universeHash
	s.universeVersion = snapshot.spec.Universe.Version
	s.lastGrid = snapshot.spec.GridTime
	if !warmup {
		s.latest = frame
	} else {
		s.warmSnapshot = snapshot.id
	}
	s.revision++
	if warmup {
		return Frame{}, nil
	}
	return cloneFrame(frame), nil
}

// appendNodeValue grows a decision-grid output with less spare capacity
// than append's small-slice doubling. Series still owns logical appends and
// timestamp checks, and the normal trimming pass controls retained length.
func appendNodeValue(series *ta.Series, value float64) {
	length := len(series.Data)
	if length >= 128 && length == cap(series.Data) {
		data := make([]float64, length, length+length*3/8)
		copy(data, series.Data)
		series.Data = data
	}
	series.Append(value)
}

// fork copies only bounded computation state, not the raw version archive.
// banta v0.4.1 CopyTo shares Data and recreates ID/Time; restore those fields
// after cloning so abandoned work cannot mutate live arrays or cache identity.
func (s *Session) fork() (*Session, uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	copy := &Session{plan: s.plan, contextHash: s.contextHash, universeHash: s.universeHash, universeVersion: s.universeVersion, revision: s.revision, assets: make(map[int32]*assetState, len(s.assets)), latest: cloneFrame(s.latest), lastGrid: s.lastGrid, warmSnapshot: s.warmSnapshot, updates: slices.Clone(s.updates), side: s.side.fork()}
	for sid, asset := range s.assets {
		for _, series := range asset.env.Items {
			if series.More != nil && series.DupMore == nil {
				if _, immutable := series.More.(float64); !immutable {
					return nil, 0, errors.New("factor: indicator state has no safe clone contract")
				}
			}
		}
		hasExtraState := false
		asset.env.Data.Range(func(_, _ any) bool { hasExtraState = true; return false })
		if hasExtraState {
			return nil, 0, errors.New("factor: environment extra state has no safe clone contract")
		}
		env := asset.env.Clone()
		for id, series := range env.Items {
			series.ID = id
			series.Time = asset.env.Items[id].Time
			series.Data = slices.Clone(series.Data)
		}
		nodes := make([]*ta.Series, len(asset.nodes))
		for i, series := range asset.nodes {
			if series != nil {
				nodes[i] = env.Items[series.ID]
			}
		}
		technical := cloneTechnical(asset.technical, env)
		copy.assets[sid] = &assetState{env: env, nodes: nodes, technical: technical}
	}
	subAssets, err := s.forkSubAssets()
	if err != nil {
		return nil, 0, err
	}
	copy.subAssets = subAssets
	return copy, s.revision, nil
}

func (s *Session) commit(candidate *Session, baseRevision uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.revision != baseRevision {
		return errors.New("factor: computation owner advanced while round was running")
	}
	s.contextHash = candidate.contextHash
	s.universeHash = candidate.universeHash
	s.universeVersion = candidate.universeVersion
	s.revision = candidate.revision
	s.assets = candidate.assets
	s.subAssets = candidate.subAssets
	s.latest = candidate.latest
	s.lastGrid = candidate.lastGrid
	s.warmSnapshot = candidate.warmSnapshot
	s.updates = candidate.updates
	candidate.side.inputs = s.side.inputs
	s.side = candidate.side
	return nil
}

func (p *Plan) snapshotIdentity(snapshot *Snapshot) (string, error) {
	if snapshot == nil || !snapshot.status.Ready {
		return "", ErrSnapshotIncomplete
	}
	var contextHash string
	var err error
	if refs := p.ReferenceSymbols(); len(refs) > 0 {
		refSIDs := make(map[string]int32, len(refs))
		for _, sym := range refs {
			if sid, ok := snapshot.ResolveSymbolSID(sym); ok {
				refSIDs[sym] = sid
			}
		}
		contextHash, err = contentHash(struct {
			Schemas, SourceVersions map[string]string
			Adjustment, Visibility  string
			TrackedQuotesOnly       bool
			ReferenceSIDs           map[string]int32
		}{snapshot.spec.Schemas, snapshot.spec.SourceVersions, snapshot.spec.AdjustmentVersion, snapshot.spec.VisibilityPolicy, snapshot.spec.TrackedQuotesOnly, refSIDs})
	} else {
		contextHash, err = contentHash(struct {
			Schemas, SourceVersions map[string]string
			Adjustment, Visibility  string
			TrackedQuotesOnly       bool
		}{snapshot.spec.Schemas, snapshot.spec.SourceVersions, snapshot.spec.AdjustmentVersion, snapshot.spec.VisibilityPolicy, snapshot.spec.TrackedQuotesOnly})
	}
	if err != nil {
		return "", err
	}
	expected := make(map[StreamKey]bool)
	for _, key := range snapshot.status.Expected {
		expected[key] = true
	}
	if err := p.validateSnapshotStreams(snapshot, expected); err != nil {
		return "", err
	}
	return contextHash, nil
}

func (s *Session) evaluateTS(index int, node compiledNode, asset *assetState, sid int32, pos int, snapshot *Snapshot, rc *roundColumns) Numeric {
	switch node.kind {
	case kindField:
		return snapshot.Numeric(sid, node.spec.Source, node.spec.SourceTimeFrame, node.spec.Field)
	case kindRefField:
		return snapshot.RefNumeric(node.spec.RefSymbol, node.spec.Source, node.spec.SourceTimeFrame, node.spec.Field)
	case kindSectorCode:
		return evaluateSectorCode(snapshot, sid)
	case kindLag, kindReturn, kindEMA, kindStddev:
		return evaluateWindow(index, node, asset, rc.cols[node.inputs[0]][pos])
	case kindBound, kindTechnical, kindCustom:
	default:
		return Numeric{math.NaN(), NotNumeric}
	}
	var inputs []Numeric
	if node.kind == kindCustom {
		// User code may retain its argument; give it a private slice.
		inputs = make([]Numeric, len(node.inputs))
	} else {
		if cap(s.inBuf) < len(node.inputs) {
			s.inBuf = make([]Numeric, len(node.inputs))
		}
		inputs = s.inBuf[:len(node.inputs)]
	}
	for i, dep := range node.inputs {
		inputs[i] = rc.cols[dep][pos]
	}
	switch node.kind {
	case kindCustom:
		return normalized(node.evaluate(inputs))
	case kindBound:
		return node.bound(inputs)
	default:
		return asset.evaluateTechnical(index, node, inputs)
	}
}

// evaluateWindow advances the lag/return/ema/stddev operators on the node's input series.
func evaluateWindow(index int, node compiledNode, asset *assetState, input Numeric) Numeric {
	series := asset.nodes[node.inputs[0]]
	period := int(node.spec.Parameters["period"])
	var value float64
	switch node.kind {
	case kindLag:
		value = series.Get(period)
	case kindReturn:
		value = ta.ROCR(series, period).Get(0) - 1
	case kindEMA:
		value = ta.EMA(series, period).Get(0)
	default: // kindStddev
		ddof := int(node.spec.Parameters["ddof"])
		stdInput := series
		if ddof >= 10 {
			// banta.StdDevBy keys its sub-series cache on period*10+ddof, which
			// collides across distinct (period, ddof) pairs when ddof >= 10.
			if asset.technical == nil {
				asset.technical = make([][]*ta.Series, len(asset.nodes))
			}
			dedicated := asset.technical[index]
			if dedicated == nil {
				dedicated = []*ta.Series{asset.env.NewSeries(nil)}
				asset.technical[index] = dedicated
			}
			dedicated[0].Append(input.Value)
			stdInput = dedicated[0]
		}
		result, _ := ta.StdDevBy(stdInput, period, ddof)
		value = result.Get(0)
	}
	result := numeric(value)
	if result.Validity != Valid {
		if input.Validity != Valid && node.kind != kindLag {
			return Numeric{math.NaN(), input.Validity}
		}
		result.Validity = Warmup
	}
	return result
}
