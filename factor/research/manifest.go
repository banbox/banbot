package research

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"slices"
	"sort"

	fcore "github.com/banbox/banbot/factor/core"
	finputs "github.com/banbox/banbot/factor/inputs"
	fportfolio "github.com/banbox/banbot/factor/portfolio"
	"github.com/banbox/banbot/pkg/stats"
)

type PortfolioDefinition struct {
	Builder                     string
	BuilderConfigHash           string `json:",omitempty"`
	K                           int
	LongNotional, ShortNotional float64
	LongMinScore                *float64 `json:",omitempty"`
	ShortMaxScore               *float64 `json:",omitempty"`
	UnfilledSlotPolicy          string   `json:",omitempty"`
	AssetCap                    float64  `json:",omitempty"`
	DriftThreshold              float64  `json:",omitempty"`
	Mode                        fportfolio.PortfolioMode
	Policy                      string                         `json:",omitempty"`
	PolicyParams                json.RawMessage                `json:",omitempty"`
	Rebalance                   *fportfolio.RebalanceConfig    `json:",omitempty"`
	Selection                   *fportfolio.SelectionConfig    `json:",omitempty"`
	Holding                     *fportfolio.HoldingConfig      `json:",omitempty"`
	Transition                  *fportfolio.TransitionConfig   `json:",omitempty"`
	Allocation                  *fportfolio.AllocationConfig   `json:",omitempty"`
	Universe                    *finputs.RollingUniverseConfig `json:",omitempty"`
}
type CostSpec struct {
	FeeRate, SlippageRate float64
	FundingPolicy         string
	// FundingApr (081): approximate funding of weights-mode books, percent per year (10 = 10%/y), accrued between
	// price marks on the NET long notional max(0, long - short) of the whole book (BtFeatureLevel 13; before: on every
	// long leg); a net short book pays and receives nothing. 0 = off (explicit-zero as declared).
	FundingApr float64 `json:",omitempty"`
}
type SnapshotReference struct {
	ID, ContentDigest, AdjustmentVersion string
	Schemas, SourceVersions              map[string]string
	Revisions                            map[string]uint64
}
type ManifestSpec struct {
	Currency                                                        string
	CodeRevision, FactorPlanHash, UniverseVersion, VisibilityPolicy string
	ExecutionMode, LatencyAssumption                                string
	StaticUniverse                                                  bool
	Combo                                                           ComboSpec
	Portfolio                                                       PortfolioDefinition
	Labels                                                          []LabelSpec
	Parameters                                                      map[string]float64
	Costs                                                           CostSpec
	Snapshots                                                       []SnapshotReference
}
type Manifest struct {
	spec             ManifestSpec
	id, strategyHash string
	diagnostics      []fportfolio.Diagnostic
}

// CloneManifestSpec copies owned containers without validation or normalization.
func CloneManifestSpec(s ManifestSpec) ManifestSpec {
	s.Portfolio = ClonePortfolioDefinition(s.Portfolio)
	s.Combo = CloneComboSpec(s.Combo)
	s.Parameters = maps.Clone(s.Parameters)
	s.Labels = slices.Clone(s.Labels)
	s.Snapshots = slices.Clone(s.Snapshots)
	for i, ref := range s.Snapshots {
		ref.Schemas = maps.Clone(ref.Schemas)
		ref.SourceVersions = maps.Clone(ref.SourceVersions)
		ref.Revisions = maps.Clone(ref.Revisions)
		s.Snapshots[i] = ref
	}
	return s
}
func hashJSON(v any) (string, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}
func BuildManifest(spec ManifestSpec) (*Manifest, error) {
	if err := validateManifestSpec(spec); err != nil {
		return nil, err
	}
	spec, err := canonicalManifestSpec(spec)
	if err != nil {
		return nil, err
	}
	// The definition is mode-independent; execution assumptions, snapshot
	// lineage and the realized universe belong only to the run manifest.
	strategy := struct {
		CodeRevision, FactorPlanHash, Currency string
		Combo                                  ComboSpec
		Portfolio                              PortfolioDefinition
		Labels                                 []LabelSpec
		Parameters                             map[string]float64
		Costs                                  CostSpec
	}{spec.CodeRevision, spec.FactorPlanHash, spec.Currency, spec.Combo, spec.Portfolio, spec.Labels, spec.Parameters, spec.Costs}
	sh, err := hashJSON(strategy)
	if err != nil {
		return nil, err
	}
	id, err := hashJSON(spec)
	if err != nil {
		return nil, err
	}
	m := &Manifest{spec: spec, id: id, strategyHash: sh}
	if spec.StaticUniverse {
		m.diagnostics = append(m.diagnostics, fportfolio.Diagnostic{Code: "static-universe", Detail: "static membership may contain survivorship bias"})
	}
	for _, label := range spec.Labels {
		if label.Overlapping {
			m.diagnostics = append(m.diagnostics, fportfolio.Diagnostic{Code: "overlapping-labels", Detail: label.Name + ": ICIR is descriptive; no independent-sample significance claim"})
		}
	}
	return m, nil
}

// validateManifestSpec checks completeness, portfolio/cost bounds and label specs.
func validateManifestSpec(spec ManifestSpec) error {
	if err := spec.Portfolio.ValidatePolicy(); err != nil {
		return err
	}
	legacyBuilder := spec.Portfolio.EffectivePolicy() == "" || spec.Portfolio.Builder == "top-bottom-k-v1"
	if spec.Currency == "" || spec.CodeRevision == "" || spec.FactorPlanHash == "" || spec.UniverseVersion == "" || spec.VisibilityPolicy == "" || spec.ExecutionMode == "" || spec.LatencyAssumption == "" || (legacyBuilder && spec.Portfolio.K <= 0 && spec.Portfolio.Builder == "") || spec.Costs.FundingPolicy == "" {
		return errors.New("research: incomplete reproducibility manifest")
	}
	if len(spec.Labels) == 0 && (spec.ExecutionMode == "research" || IsHistoryMethod(spec.Combo.Method)) {
		return errors.New("research: research and history-IC manifests require labels")
	}
	if spec.Portfolio.LongNotional < 0 || spec.Portfolio.ShortNotional < 0 || (legacyBuilder && spec.Portfolio.LongNotional+spec.Portfolio.ShortNotional <= 0 && spec.Portfolio.Builder == "") || !stats.IsFinite(spec.Portfolio.LongNotional+spec.Portfolio.ShortNotional) {
		return errors.New("research: invalid portfolio notional fractions")
	}
	if spec.Costs.FeeRate < 0 || spec.Costs.SlippageRate < 0 {
		return errors.New("research: negative cost rate")
	}
	for _, label := range spec.Labels {
		if err := validateLabelSpec(label); err != nil {
			return err
		}
	}
	return nil
}

// canonicalManifestSpec clones the spec, sorts/deduplicates columns, labels and
// snapshots, and rejects duplicate or incomplete lineage.
func canonicalManifestSpec(spec ManifestSpec) (ManifestSpec, error) {
	spec = CloneManifestSpec(spec)
	sort.Strings(spec.Combo.Columns)
	spec.Combo.Columns = slices.Compact(spec.Combo.Columns)
	sort.Slice(spec.Labels, func(i, j int) bool { return spec.Labels[i].Name < spec.Labels[j].Name })
	sort.Slice(spec.Snapshots, func(i, j int) bool { return spec.Snapshots[i].ID < spec.Snapshots[j].ID })
	for i, ref := range spec.Snapshots {
		if ref.ID == "" || ref.ContentDigest == "" || len(ref.Schemas) == 0 || len(ref.SourceVersions) == 0 || (i > 0 && spec.Snapshots[i-1].ID == ref.ID) {
			return ManifestSpec{}, errors.New("research: invalid snapshot lineage")
		}
	}
	for i, label := range spec.Labels {
		if i > 0 && spec.Labels[i-1].Name == label.Name {
			return ManifestSpec{}, errors.New("research: duplicate manifest label")
		}
	}
	return spec, nil
}
func (m *Manifest) ID() string                           { return m.id }
func (m *Manifest) StrategyHash() string                 { return m.strategyHash }
func (m *Manifest) Spec() ManifestSpec                   { return CloneManifestSpec(m.spec) }
func (m *Manifest) Diagnostics() []fportfolio.Diagnostic { return slices.Clone(m.diagnostics) }

// WritePanel emits one deterministic JSON row per selected scalar. Invalid
// numbers encode as null plus validity, retaining missing/NULL distinctions.
func WritePanel(w io.Writer, frame fcore.Frame, columns []string, sids []int32) error {
	columns = slices.Clone(columns)
	sort.Strings(columns)
	columns = slices.Compact(columns)
	encoder := json.NewEncoder(w)
	for _, sid := range uniqueSIDs(sids) {
		for _, name := range columns {
			n, exists := frame.Values[name][sid]
			if !exists {
				n.Validity = fcore.Missing
			}
			var value *float64
			if valid(n) {
				v := n.Value
				value = &v
			}
			row := struct {
				SnapshotID   string
				DecisionTime int64
				SID          int32
				Column       string
				Value        *float64
				Validity     fcore.Validity
			}{frame.SnapshotID, frame.DecisionTime, sid, name, value, n.Validity}
			if err := encoder.Encode(row); err != nil {
				return err
			}
		}
	}
	return nil
}
