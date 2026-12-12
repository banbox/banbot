package factor

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
)

type NodeKind string

const (
	TS    NodeKind = "TS"
	CS    NodeKind = "CS"
	GROUP NodeKind = "GROUP"
)

type StageKind string

const (
	StageTS StageKind = "TS"
	StageCS StageKind = "CS"
)

// Stage describes one topological evaluation barrier in a compiled Plan.
// Execution alternates per-asset time-series/pointwise evaluation (StageTS)
// and cross-sectional/group evaluation across the active universe (StageCS).
type Stage struct {
	Index int
	Kind  StageKind
	Nodes []string
}

type planStage struct {
	kind  StageKind
	nodes []int
}

type NodeSpec struct {
	Operator                 string
	Version                  string
	Kind                     NodeKind
	Source                   string
	SourceTimeFrame          string
	Field                    string
	GroupField               string
	RefSymbol                string
	TimeFrame                string
	Parameters               map[string]float64
	OutputType               string
	MissingPolicy            string
	AvailabilityPolicy       string
	SamplingPolicy           string
	MaxAge                   int64
	ReferenceUniverse        string
	UniverseTransitionPolicy string
	WarmupLength             int
	StateRetention           int
	Incremental              bool
	Batch                    bool
}

// Node is a Go builder definition. Compile copies its declaration; mutating
// builder objects afterwards cannot change a compiled plan/cache identity.
type Node struct {
	Spec     NodeSpec
	Inputs   []*Node
	Evaluate func([]Numeric) Numeric
}

func node(operator string, kind NodeKind, inputs ...*Node) *Node {
	timeframe := ""
	if len(inputs) > 0 && inputs[0] != nil {
		timeframe = inputs[0].Spec.TimeFrame
	}
	version := "builtin-1/banta-0.4.1"
	if kind == CS || kind == GROUP {
		version = "builtin-2/banta-0.4.1"
	}
	return &Node{Spec: NodeSpec{Operator: operator, Version: version, Kind: kind, TimeFrame: timeframe, Parameters: map[string]float64{}, OutputType: "float64+validity", MissingPolicy: "skip-invalid", AvailabilityPolicy: "closed-visible", SamplingPolicy: "source-events", ReferenceUniverse: "snapshot-reference", UniverseTransitionPolicy: "continue-per-asset", Incremental: true, Batch: true}, Inputs: inputs}
}

func Field(source, field, timeframe string) *Node {
	n := node("field", TS)
	n.Spec.Source = source
	n.Spec.Field = field
	n.Spec.TimeFrame = timeframe
	return n
}

// AsOfField explicitly samples a slower/event source on the decision grid.
// Downstream TS periods count decision observations, NOT source publications.
// To compute a native daily indicator, supply its output as a daily source and
// sample that output here; this method never pretends hourly samples are days.
func AsOfField(source, field, sourceTimeFrame, decisionTimeFrame string, maxAge int64) *Node {
	n := Field(source, field, decisionTimeFrame)
	n.Spec.SourceTimeFrame = sourceTimeFrame
	n.Spec.AvailabilityPolicy = "asof-latest"
	n.Spec.SamplingPolicy = "decision-grid"
	n.Spec.MaxAge = maxAge
	return n
}
func Lag(input *Node, period int) *Node {
	n := node("lag", TS, input)
	n.Spec.Parameters["period"] = float64(period)
	return n
}
func Return(input *Node, period int) *Node {
	n := node("return", TS, input)
	n.Spec.Parameters["period"] = float64(period)
	return n
}
func EMA(input *Node, period int) *Node {
	n := node("ema", TS, input)
	n.Spec.Parameters["period"] = float64(period)
	return n
}
func StdDev(input *Node, period, ddof int) *Node {
	n := node("stddev", TS, input)
	n.Spec.Parameters["period"] = float64(period)
	n.Spec.Parameters["ddof"] = float64(ddof)
	return n
}
func Rank(input *Node) *Node    { return node("rank", CS, input) }
func PctRank(input *Node) *Node { return node("pct-rank", CS, input) }
func ZScore(input *Node) *Node  { return node("zscore", CS, input) }

// RobustZScore centers at the reference median and scales by 1.4826*MAD.
func RobustZScore(input *Node) *Node { return node("robust-zscore", CS, input) }
func MADWinsorize(input *Node, multiple float64) *Node {
	n := node("mad-winsorize", CS, input)
	n.Spec.Parameters["multiple"] = multiple
	return n
}
func Winsorize(input *Node, tail float64) *Node {
	n := node("winsorize", CS, input)
	n.Spec.Parameters["tail"] = tail
	return n
}
func Quantile(input *Node, q float64) *Node {
	n := node("quantile", CS, input)
	n.Spec.Parameters["q"] = q
	return n
}
func CsMean(input *Node) *Node { return node("cs-mean", CS, input) }
func CsSum(input *Node) *Node  { return node("cs-sum", CS, input) }

// GroupDemean samples the latest classification without an age limit for
// compatibility. Use GroupDemeanByField to declare an explicit sampling contract.
func GroupDemean(input *Node, source, field string, sourceTimeFrame ...string) *Node {
	n := node("group-demean", GROUP, input)
	n.Spec.AvailabilityPolicy = "asof-latest"
	n.Spec.SamplingPolicy = "decision-grid"
	n.Spec.Source = source
	n.Spec.GroupField = field
	if len(sourceTimeFrame) > 0 {
		n.Spec.SourceTimeFrame = sourceTimeFrame[0]
	}
	return n
}

// GroupZScore retains the same unlimited-age latest contract as GroupDemean.
func GroupZScore(input *Node, source, field string, sourceTimeFrame ...string) *Node {
	n := node("group-zscore", GROUP, input)
	n.Spec.AvailabilityPolicy = "asof-latest"
	n.Spec.SamplingPolicy = "decision-grid"
	n.Spec.Source = source
	n.Spec.GroupField = field
	if len(sourceTimeFrame) > 0 {
		n.Spec.SourceTimeFrame = sourceTimeFrame[0]
	}
	return n
}

// GroupDemeanByField preserves the raw classification field's sampling contract.
// The field is a declaration, not a numeric dependency: string and NULL values
// continue to come directly from Snapshot.Values. Unlike GroupDemean's legacy
// latest-value default, Field requires a current closed event and AsOfField
// enforces its declared max age.
func GroupDemeanByField(input, field *Node) *Node {
	return groupByField("group-demean", input, field)
}

// GroupZScoreByField uses the same raw classification contract as GroupDemeanByField.
func GroupZScoreByField(input, field *Node) *Node {
	return groupByField("group-zscore", input, field)
}

func groupByField(operator string, input, field *Node) *Node {
	n := node(operator, GROUP, input)
	if field == nil {
		return n // Compile reports the missing classification declaration.
	}
	spec := field.Spec
	if spec.Operator == "sector-code" && spec.TimeFrame == n.Spec.TimeFrame && len(field.Inputs) == 0 && field.Evaluate == nil {
		if operator == "group-demean" {
			return SectorDemean(input)
		}
		return SectorZScore(input)
	}
	if spec.SourceTimeFrame == "" {
		spec.SourceTimeFrame = spec.TimeFrame
	}
	if spec.Operator != "field" || spec.TimeFrame != n.Spec.TimeFrame {
		return n
	}
	if err := validateNode(spec, len(field.Inputs), field.Evaluate != nil); err != nil {
		return n
	}
	n.Spec.Source = spec.Source
	n.Spec.SourceTimeFrame = spec.SourceTimeFrame
	n.Spec.GroupField = spec.Field
	n.Spec.AvailabilityPolicy = spec.AvailabilityPolicy
	n.Spec.SamplingPolicy = spec.SamplingPolicy
	n.Spec.MaxAge = spec.MaxAge
	return n
}
func Residual(y, x *Node) *Node { return node("residual", GROUP, y, x) }

// MultiResidual fits an intercept and all exposures on the reference pool.
func MultiResidual(y *Node, exposures ...*Node) *Node {
	return node("multi-residual", GROUP, append([]*Node{y}, exposures...)...)
}

// WeightedResidual additionally requires positive, PIT-visible fit weights.
func WeightedResidual(y, weights *Node, exposures ...*Node) *Node {
	return node("weighted-residual", GROUP, append([]*Node{y, weights}, exposures...)...)
}

// Custom declares a versioned pure pointwise Go evaluator with explicit
// dependencies. Stateful custom indicators require a separate tested contract;
// they must not hide mutable state in this callback.
func Custom(version string, inputs []*Node, evaluate func([]Numeric) Numeric) *Node {
	n := node("custom", TS, inputs...)
	n.Spec.Version = version
	n.Evaluate = evaluate
	return n
}
func Linear(inputs []*Node, weights []float64) *Node {
	n := node("linear", TS, inputs...)
	for i, w := range weights {
		n.Spec.Parameters[fmt.Sprintf("weight%d", i)] = w
	}
	return n
}

type Builder struct{ outputs map[string]*Node }

func New() *Builder                                  { return &Builder{outputs: make(map[string]*Node)} }
func (b *Builder) Add(name string, n *Node) *Builder { b.outputs[name] = n; return b }
func (b *Builder) Compile() (*Plan, error)           { return Compile(b.outputs) }

type compiledNode struct {
	id       string
	spec     NodeSpec
	inputs   []int
	evaluate func([]Numeric) Numeric
	// kind and bound are resolved once by bindNode when the plan is compiled.
	kind  nodeKind
	bound func([]Numeric) Numeric
}
type Plan struct {
	hash        string
	nodes       []compiledNode
	stages      []planStage
	outputs     map[string]int
	timeframe   string
	retention   int
	warmup      int
	subMeta     *subTFPlanMeta
	nodeHistory []bool
	side        *planSideMeta
}

func (p *Plan) Hash() string        { return p.hash }
func (p *Plan) NodeCount() int      { return len(p.nodes) }
func (p *Plan) StageCount() int     { return len(p.stages) }
func (p *Plan) WarmupLength() int   { return p.warmup }
func (p *Plan) StateRetention() int { return p.retention }
func (p *Plan) TimeFrame() string   { return p.timeframe }

// Stages returns an independent copy of the compiled topological evaluation
// stages alternating StageTS and StageCS barriers.
func (p *Plan) Stages() []Stage {
	out := make([]Stage, len(p.stages))
	for i, s := range p.stages {
		ids := make([]string, len(s.nodes))
		for j, nodeIdx := range s.nodes {
			ids[j] = p.nodes[nodeIdx].id
		}
		out[i] = Stage{Index: i, Kind: s.kind, Nodes: ids}
	}
	return out
}

type InputSpec struct {
	Source       string
	TimeFrame    string
	Fields       []string
	WarmupLength int
	AsOfLatest   bool
	MaxAge       int64
}

// Inputs exposes the actual raw subscription union without importing data or
// strategies. Fields are sorted and independent copies, suitable for runners.
func (p *Plan) Inputs() []InputSpec {
	plain, _ := p.buildInputs()
	return plain
}
func (p *Plan) Outputs() []string {
	names := slices.Collect(maps.Keys(p.outputs))
	sort.Strings(names)
	return names
}

func Compile(outputs map[string]*Node) (*Plan, error) {
	if len(outputs) == 0 {
		return nil, errors.New("factor: empty inference plan")
	}
	plan := &Plan{outputs: make(map[string]int), retention: 2}
	type nodeVisitKey struct {
		node       *Node
		expectedTF string
	}
	visiting := make(map[*Node]bool)
	visited := make(map[nodeVisitKey]int)
	canonicalNodes := make(map[string]int)
	var visitNode func(*Node, string) (int, error)
	visitNode = func(n *Node, expectedTF string) (int, error) {
		if n == nil {
			return 0, errors.New("factor: nil dependency")
		}
		if visiting[n] {
			return 0, errors.New("factor: cyclic dependency")
		}
		vKey := nodeVisitKey{n, expectedTF}
		if index, ok := visited[vKey]; ok {
			return index, nil
		}
		visiting[n] = true
		spec := n.Spec
		spec.Parameters = maps.Clone(spec.Parameters)
		if spec.Source != "" && spec.SourceTimeFrame == "" {
			spec.SourceTimeFrame = spec.TimeFrame
		}
		if spec.Operator == opAsOfNode && spec.SourceTimeFrame == "" && len(n.Inputs) == 1 && n.Inputs[0] != nil {
			spec.SourceTimeFrame = n.Inputs[0].Spec.TimeFrame
		}
		if spec.Operator == "label" {
			return 0, errors.New("factor: inference cannot depend on label namespace")
		}
		if err := validateNode(spec, len(n.Inputs), n.Evaluate != nil); err != nil {
			return 0, err
		}
		if expectedTF == "" {
			if plan.timeframe == "" {
				plan.timeframe = spec.TimeFrame
			} else if plan.timeframe != spec.TimeFrame {
				return 0, errors.New("factor: mixed timeframes require explicitly resampled input")
			}
			expectedTF = plan.timeframe
		} else if spec.TimeFrame != expectedTF {
			return 0, errors.New("factor: mixed timeframes require explicitly resampled input")
		}
		childTF := spec.TimeFrame
		if spec.Operator == opAsOfNode {
			childTF = spec.SourceTimeFrame
		}
		inputs := make([]int, len(n.Inputs))
		dependencyIDs := make([]string, len(inputs))
		dependencyWarmup := 0
		for i, input := range n.Inputs {
			index, err := visitNode(input, childTF)
			if err != nil {
				return 0, err
			}
			inputs[i] = index
			dependencyIDs[i] = plan.nodes[index].id
			dependencyWarmup = max(dependencyWarmup, plan.nodes[index].spec.WarmupLength)
		}
		period := int(spec.Parameters["period"])
		if _, technical := indicatorDefinition(spec.Operator); technical {
			warmup, retention := indicatorLookback(spec)
			spec.WarmupLength = dependencyWarmup + warmup
			spec.StateRetention = max(spec.StateRetention, retention)
		} else {
			switch spec.Operator {
			case opAsOfNode:
				warm, err := asofNodeWarmup(spec, dependencyWarmup)
				if err != nil {
					return 0, err
				}
				spec.WarmupLength = warm
				spec.StateRetention = max(spec.StateRetention, 1)
			case "lag", "return":
				spec.WarmupLength = dependencyWarmup + period
				spec.StateRetention = max(spec.StateRetention, period+1)
			case "ema", "stddev":
				spec.WarmupLength = dependencyWarmup + period - 1
				spec.StateRetention = max(spec.StateRetention, period)
			default:
				spec.WarmupLength = max(spec.WarmupLength, dependencyWarmup)
				spec.StateRetention = max(spec.StateRetention, 1)
			}
		}
		id, err := contentHash(struct {
			Spec         NodeSpec
			Dependencies []string
		}{spec, dependencyIDs})
		if err != nil {
			return 0, err
		}
		if index, exists := canonicalNodes[id]; exists {
			visited[vKey] = index
			delete(visiting, n)
			return index, nil
		}
		index := len(plan.nodes)
		cn := compiledNode{id: id, spec: spec, inputs: inputs, evaluate: n.Evaluate}
		bindNode(&cn)
		plan.nodes = append(plan.nodes, cn)
		canonicalNodes[id] = index
		visited[vKey] = index
		delete(visiting, n)
		if spec.TimeFrame == plan.timeframe {
			plan.retention = max(plan.retention, spec.StateRetention)
			plan.warmup = max(plan.warmup, spec.WarmupLength)
		}
		return index, nil
	}
	names := slices.Collect(maps.Keys(outputs))
	sort.Strings(names)
	for _, name := range names {
		if name == "" {
			return nil, errors.New("factor: empty output name")
		}
		index, err := visitNode(outputs[name], plan.timeframe)
		if err != nil {
			return nil, err
		}
		plan.outputs[name] = index
	}
	plan.stages = buildPlanStages(plan.nodes)
	plan.subMeta = compileSubTFMeta(plan)
	side, sideErr := compileSideMeta(plan)
	if sideErr != nil {
		return nil, sideErr
	}
	plan.side = side
	plan.nodeHistory = make([]bool, len(plan.nodes))
	for i, node := range plan.nodes {
		if plan.isSubTFNode(i) {
			continue
		}
		// Keep this in sync with the history readers in Session.evaluateTS.
		switch node.spec.Operator {
		case "lag", "return", "ema", "stddev":
			plan.nodeHistory[node.inputs[0]] = true
		}
	}
	ids := make([]string, len(plan.nodes))
	for i, n := range plan.nodes {
		ids[i] = n.id
	}
	stageNodes := make([][]int, len(plan.stages))
	for i, s := range plan.stages {
		stageNodes[i] = s.nodes
	}
	var err error
	plan.hash, err = contentHash(struct {
		Nodes   []string
		Stages  [][]int
		Outputs map[string]int
	}{ids, stageNodes, plan.outputs})
	return plan, err
}

func buildPlanStages(nodes []compiledNode) []planStage {
	if len(nodes) == 0 {
		return nil
	}
	nodeStage := make([]int, len(nodes))
	maxStage := 0
	for i, n := range nodes {
		wantKind := StageTS
		if n.spec.Kind != TS {
			wantKind = StageCS
		}
		s := 0
		for _, dep := range n.inputs {
			s = max(s, nodeStage[dep])
		}
		stageKind := StageTS
		if s%2 == 1 {
			stageKind = StageCS
		}
		if stageKind != wantKind {
			s++
		}
		nodeStage[i] = s
		maxStage = max(maxStage, s)
	}
	stages := make([]planStage, maxStage+1)
	for s := range stages {
		kind := StageTS
		if s%2 == 1 {
			kind = StageCS
		}
		stages[s].kind = kind
	}
	for i, s := range nodeStage {
		stages[s].nodes = append(stages[s].nodes, i)
	}
	return stages
}

func validateNode(spec NodeSpec, count int, custom bool) error {
	if spec.Version == "" || spec.TimeFrame == "" || spec.OutputType != "float64+validity" || spec.MissingPolicy != "skip-invalid" || (spec.AvailabilityPolicy != "closed-visible" && spec.AvailabilityPolicy != "asof-latest") || !spec.Incremental {
		return fmt.Errorf("factor: incomplete or unsupported node contract %s", spec.Operator)
	}
	if spec.SamplingPolicy != "source-events" && spec.SamplingPolicy != "decision-grid" {
		return errors.New("factor: explicit sampling policy required")
	}
	groupField := spec.Operator == "group-demean" || spec.Operator == "group-zscore"
	allowZeroAsOfAge := groupField || spec.Operator == opAsOfNode || spec.Operator == opFinField || spec.Operator == opStaleFlag
	// Legacy Go group builders and AsOfNode permit unlimited-age latest values.
	// Explicit ByField builders validate the Field contract before copying it.
	if spec.AvailabilityPolicy == "asof-latest" && (spec.SamplingPolicy != "decision-grid" || spec.MaxAge < 0 || (spec.MaxAge == 0 && !allowZeroAsOfAge)) {
		return errors.New("factor: asof source requires decision-grid sampling and positive max age (legacy groups permit zero)")
	}
	if (spec.Operator == "field" || spec.Operator == opRefField || groupField) && spec.SourceTimeFrame != spec.TimeFrame && spec.AvailabilityPolicy != "asof-latest" {
		return errors.New("factor: mixed source timeframe requires explicit asof sampling")
	}
	if spec.RefSymbol != "" && spec.Operator != opRefField {
		return errors.New("factor: reference symbol is only valid on ref-field")
	}
	if spec.Kind != TS && spec.Kind != CS && spec.Kind != GROUP {
		return errors.New("factor: invalid node kind")
	}
	if spec.WarmupLength < 0 || spec.StateRetention < 0 {
		return errors.New("factor: negative warmup/retention")
	}
	expectedKind := TS
	switch spec.Operator {
	case "rank", "pct-rank", "zscore", "winsorize", "quantile", "robust-zscore", "mad-winsorize", "cs-mean", "cs-sum":
		expectedKind = CS
	case "group-demean", "group-zscore", "residual", "multi-residual", "weighted-residual",
		"sector-demean", "sector-zscore", "sector-rank", "sector-pct-rank", "quantile-group-demean", "quantile-group-zscore", "quantile-group-rank", "quantile-group-pct-rank":
		expectedKind = GROUP
	}
	if spec.Kind != expectedKind {
		return errors.New("factor: operator node kind mismatch")
	}
	if spec.Kind != TS && spec.ReferenceUniverse != "snapshot-reference" {
		return errors.New("factor: undeclared reference universe")
	}
	if spec.UniverseTransitionPolicy != "continue-per-asset" {
		return errors.New("factor: unsupported universe transition policy")
	}
	if _, err := contentHash(spec.Parameters); err != nil {
		return err
	}
	for _, value := range spec.Parameters {
		if numeric(value).Validity != Valid {
			return errors.New("factor: non-finite node parameter")
		}
	}
	if custom {
		if count == 0 {
			return errors.New("factor: custom node requires explicit dependencies")
		}
		if spec.Operator != "custom" || spec.Kind != TS {
			return errors.New("factor: custom evaluator must be a declared TS custom node")
		}
		return nil
	}
	if contract, exists := indicatorDefinition(spec.Operator); exists {
		return validateIndicator(spec, count, contract)
	}
	if isSectorOrQuantileOperator(spec.Operator) {
		return validateSectorOrQuantileNode(spec, count)
	}
	if handled, err := validateSideNode(spec, count); handled {
		return err
	}
	if arity, ok := pointwiseArity(spec.Operator); ok {
		if count != arity {
			return fmt.Errorf("factor: %s requires %d dependencies", spec.Operator, arity)
		}
		switch spec.Operator {
		case "constant":
			if _, exists := spec.Parameters["value"]; !exists || len(spec.Parameters) != 1 {
				return errors.New("factor: constant requires one declared value")
			}
		case "clip":
			lo, okLo := spec.Parameters["lo"]
			hi, okHi := spec.Parameters["hi"]
			if !okLo || !okHi || len(spec.Parameters) != 2 {
				return errors.New("factor: clip requires lo and hi parameters")
			}
			if lo > hi {
				return errors.New("factor: clip requires lo <= hi")
			}
		default:
			if len(spec.Parameters) != 0 {
				return fmt.Errorf("factor: %s does not accept scalar parameters", spec.Operator)
			}
		}
		return nil
	}
	if handled, err := validateMTFOrRefNode(spec, count); handled {
		return err
	}
	if spec.Operator == "field" {
		if count != 0 || spec.Source == "" || spec.Field == "" {
			return errors.New("factor: field requires source/field and no dependencies")
		}
		return nil
	}
	if spec.Operator == "linear" {
		if count == 0 || len(spec.Parameters) != count {
			return errors.New("factor: linear requires one weight per dependency")
		}
		for i := 0; i < count; i++ {
			if _, exists := spec.Parameters[fmt.Sprintf("weight%d", i)]; !exists {
				return errors.New("factor: missing declared linear weight")
			}
		}
		return nil
	}
	if spec.Operator == "residual" {
		if count != 2 {
			return errors.New("factor: residual requires y and x")
		}
		return nil
	}
	if spec.Operator == "multi-residual" || spec.Operator == "weighted-residual" {
		minimum := 2
		if spec.Operator == "weighted-residual" {
			minimum = 3
		}
		if count < minimum {
			return errors.New("factor: neutralization needs response and exposures")
		}
		return nil
	}
	if count != 1 {
		return fmt.Errorf("factor: %s requires one dependency", spec.Operator)
	}
	switch spec.Operator {
	case "lag", "return", "ema", "stddev":
		period := spec.Parameters["period"]
		if period < 1 || period != float64(int(period)) {
			return errors.New("factor: positive integer period required")
		}
		if spec.Operator == "stddev" {
			ddof := spec.Parameters["ddof"]
			if ddof < 0 || ddof >= period || ddof != float64(int(ddof)) {
				return errors.New("factor: invalid ddof")
			}
		}
	case "rank", "pct-rank", "zscore", "robust-zscore", "cs-mean", "cs-sum":
		if (spec.Operator == "pct-rank" || spec.Operator == "cs-mean" || spec.Operator == "cs-sum") && len(spec.Parameters) != 0 {
			return fmt.Errorf("factor: %s does not accept scalar parameters", spec.Operator)
		}
	case "mad-winsorize":
		if spec.Parameters["multiple"] <= 0 {
			return errors.New("factor: positive MAD multiple required")
		}
	case "winsorize":
		if q := spec.Parameters["tail"]; q < 0 || q >= 0.5 {
			return errors.New("factor: winsor tail must be [0,0.5)")
		}
	case "quantile":
		if q := spec.Parameters["q"]; q < 0 || q > 1 {
			return errors.New("factor: quantile must be [0,1]")
		}
	case "group-demean", "group-zscore":
		if spec.Source == "" || spec.GroupField == "" {
			return errors.New("factor: group source/field required")
		}
	default:
		return fmt.Errorf("factor: unregistered operator %s", spec.Operator)
	}
	return nil
}

func MomentumVolatility(source, field, timeframe string, window int) (*Plan, error) {
	price := Field(source, field, timeframe)
	momentum := Return(price, window)
	volatility := StdDev(Return(price, 1), window, 0)
	zMomentum := ZScore(Winsorize(momentum, 0.01))
	zVolatility := ZScore(Winsorize(volatility, 0.01))
	return New().Add("momentum", momentum).Add("volatility", volatility).Add("score", Linear([]*Node{zMomentum, zVolatility}, []float64{1, -1})).Compile()
}
