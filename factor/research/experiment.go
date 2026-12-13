package research

import (
	"bytes"
	"container/list"
	"encoding/json"
	"errors"
	"maps"
	"math/rand"
	"os"
	"slices"
	"sort"
	"sync"

	fcore "github.com/banbox/banbot/factor/core"
	"github.com/banbox/banbot/internal/registry"
	"github.com/banbox/banbot/internal/trial"
)

type FactorMetadata struct {
	Name, Version, Description, Direction, Owner string
	Sources, Tags                                []string
}

// RandomBaselineScores produces a reproducible shuffled score cross-section,
// using only declared SIDs. Caller can derive a per-round seed explicitly and
// record that seed/schedule in its trial; no future returns select members.
func RandomBaselineScores(sids []int32, seed int64) (map[int32]fcore.Numeric, error) {
	pool := uniqueSIDs(sids)
	if len(pool) == 0 {
		return nil, errors.New("research: random baseline needs a declared pool")
	}
	for _, sid := range pool {
		if sid <= 0 {
			return nil, errors.New("research: invalid baseline SID")
		}
	}
	random := rand.New(rand.NewSource(seed))
	permutation := random.Perm(len(pool))
	scores := make(map[int32]fcore.Numeric, len(pool))
	for i, sid := range pool {
		scores[sid] = fcore.Numeric{Value: float64(permutation[i]), Validity: fcore.Valid}
	}
	return scores, nil
}

// FactorRegistry holds factor metadata by name; registrations are validated and may not repeat.
type FactorRegistry struct {
	items *registry.Registry[string, FactorMetadata]
}

// NewFactorRegistry returns an empty registry.
func NewFactorRegistry() *FactorRegistry {
	return &FactorRegistry{items: registry.New[string, FactorMetadata]("research.factor")}
}

func (r *FactorRegistry) Register(meta FactorMetadata) error {
	if meta.Name == "" || meta.Version == "" || (meta.Direction != "positive" && meta.Direction != "negative" && meta.Direction != "unsigned") {
		return errors.New("research: invalid factor metadata")
	}
	meta.Sources = slices.Clone(meta.Sources)
	meta.Tags = slices.Clone(meta.Tags)
	if err := r.items.Register(meta.Name, meta); err != nil {
		return errors.New("research: duplicate factor metadata")
	}
	return nil
}

// Snapshot returns detached copies sorted by name.
func (r *FactorRegistry) Snapshot() []FactorMetadata {
	var result []FactorMetadata
	for _, name := range registry.Names(r.items) {
		meta := r.items.Get(name)
		meta.Sources = slices.Clone(meta.Sources)
		meta.Tags = slices.Clone(meta.Tags)
		result = append(result, meta)
	}
	return result
}

type Trial struct {
	ID, Name, ManifestID, AlgorithmVersion, Baseline                    string
	Seed                                                                int64
	TrainStart, TrainEnd, SampleCutoff, AvailableAt, TestStart, TestEnd int64
	Scans                                                               int
	Parameters                                                          map[string]float64
	Metrics, OutOfSample                                                map[string]float64
	Factors                                                             []FactorMetadata
}

func cloneTrial(t Trial) Trial {
	raw, _ := json.Marshal(t)
	var copy Trial
	_ = json.Unmarshal(raw, &copy)
	return copy
}
func normalizeTrial(t Trial) (Trial, error) {
	if t.Name == "" || t.ManifestID == "" || t.AlgorithmVersion == "" || t.TrainStart <= 0 || t.TrainEnd < t.TrainStart || t.SampleCutoff > t.TrainEnd || t.AvailableAt < t.TrainEnd || t.Scans < 1 || (t.TestStart != 0 && (t.TestStart <= t.TrainEnd || t.TestEnd < t.TestStart)) {
		return Trial{}, errors.New("research: invalid trial lineage/window")
	}
	for _, values := range []map[string]float64{t.Parameters, t.Metrics, t.OutOfSample} {
		for _, v := range values {
			if !finiteValues(v) {
				return Trial{}, errors.New("research: nonfinite trial metric")
			}
		}
	}
	id := t.ID
	t.ID = ""
	hash, err := hashJSON(t)
	if err != nil {
		return Trial{}, err
	}
	if id != "" && id != hash {
		return Trial{}, errors.New("research: conflicting trial identity")
	}
	t.ID = hash
	return cloneTrial(t), nil
}

// TrialLedger is a bounded single-process append-only ledger. Open rejects
// torn/corrupt records; it never silently discards evidence after a crash.
type TrialLedger struct {
	sync.Mutex
	path    string
	maximum int
	trials  map[string]Trial
}

func OpenTrialLedger(path string, maximum int) (*TrialLedger, error) {
	if path == "" || maximum < 1 {
		return nil, errors.New("research: trial ledger needs path and limit")
	}
	l := &TrialLedger{path: path, maximum: maximum, trials: map[string]Trial{}}
	lines, err := trial.Lines(path, true)
	if errors.Is(err, os.ErrNotExist) {
		return l, nil
	}
	if errors.Is(err, trial.ErrUnterminated) {
		return nil, errors.New("research: unterminated trial ledger record; retain file for recovery")
	}
	if err != nil {
		return nil, err
	}
	for _, line := range lines {
		var rec Trial
		if err := json.Unmarshal(line, &rec); err != nil {
			return nil, err
		}
		rec, err = normalizeTrial(rec)
		if err != nil {
			return nil, err
		}
		if _, exists := l.trials[rec.ID]; exists {
			return nil, errors.New("research: duplicate ledger trial")
		}
		if len(l.trials) >= maximum {
			return nil, errors.New("research: trial ledger budget exceeded")
		}
		l.trials[rec.ID] = rec
	}
	return l, nil
}
func (l *TrialLedger) Append(t Trial) (string, error) {
	t, err := normalizeTrial(t)
	if err != nil {
		return "", err
	}
	l.Lock()
	defer l.Unlock()
	if _, exists := l.trials[t.ID]; exists {
		return t.ID, nil
	}
	if len(l.trials) >= l.maximum {
		return "", errors.New("research: trial ledger budget exceeded")
	}
	if err = trial.Append(l.path, t, trial.AppendOptions{Sync: true}); err != nil {
		return "", err
	}
	l.trials[t.ID] = t
	return t.ID, nil
}

// Records returns the ledger in the shared trial shape (the one opt writes to trials.jsonl), so the trials
// views read research and optimizer trials alike. The trial window maps to start/end, metrics to Metrics.Extra.
func (l *TrialLedger) Records() []trial.Record {
	trials := l.Trials()
	out := make([]trial.Record, len(trials))
	for i, t := range trials {
		out[i] = t.Record()
	}
	return out
}

// Record converts the trial to the shared trial shape.
func (t Trial) Record() trial.Record {
	return trial.Record{
		ID: t.ID, Group: t.Name, StartMS: t.TrainStart, EndMS: t.TrainEnd, Status: "ok",
		Params: maps.Clone(t.Parameters), Metrics: &trial.Metrics{Extra: maps.Clone(t.Metrics)},
		OutOfSample: maps.Clone(t.OutOfSample),
	}
}
func (l *TrialLedger) Trials() []Trial {
	l.Lock()
	defer l.Unlock()
	var result []Trial
	for _, trial := range l.trials {
		result = append(result, cloneTrial(trial))
	}
	slices.SortFunc(result, func(a, b Trial) int {
		if a.ID < b.ID {
			return -1
		}
		if a.ID > b.ID {
			return 1
		}
		return 0
	})
	return result
}

type TrialComparison struct {
	ID, Name, Baseline    string
	Training, OutOfSample float64
	HasOutOfSample        bool
	Scans                 int
}

// CompareTrials exposes training and held-out results in separate fields; it
// sorts by ID so comparing does not turn test performance into a selector.
func CompareTrials(trials []Trial, metric string) ([]TrialComparison, error) {
	if metric == "" {
		return nil, errors.New("research: comparison metric required")
	}
	var result []TrialComparison
	for _, trial := range trials {
		trial, err := normalizeTrial(trial)
		if err != nil {
			return nil, err
		}
		value, exists := trial.Metrics[metric]
		if !exists {
			continue
		}
		test, exists := trial.OutOfSample[metric]
		result = append(result, TrialComparison{trial.ID, trial.Name, trial.Baseline, value, test, exists, trial.Scans})
	}
	slices.SortFunc(result, func(a, b TrialComparison) int {
		if a.ID < b.ID {
			return -1
		}
		if a.ID > b.ID {
			return 1
		}
		return 0
	})
	return result, nil
}

type ParameterObservation struct {
	SID                         int32
	Group, Candidate            string
	BeginAt, EndAt, AvailableAt int64
	NetReturn                   float64
}
type ParameterSelectionSpec struct {
	TrainStart, TrainEnd, AvailableAt int64
	MinIndependentSamples             int
	PriorSamples, ConfidencePenalty   float64
	HACLag                            int
	ManifestID, AlgorithmVersion      string
	Candidates                        map[string]map[string]float64
}
type ParameterRecommendation struct {
	Candidate, Scope                      string
	Samples, IndependentSamples           int
	Mean, StandardError, Score, Shrinkage float64
}
type ParameterArtifact struct {
	ID, ManifestID, AlgorithmVersion                string
	TrainStart, TrainEnd, SampleCutoff, AvailableAt int64
	Scans                                           int
	Global                                          ParameterRecommendation
	ByGroup                                         map[string]ParameterRecommendation
	ByAsset                                         map[int32]ParameterRecommendation
	Candidates                                      map[string]map[string]float64 `json:",omitempty"`
}

// SelectParameters fits on visible training observations, counts nonoverlap
// episodes and shrinks sparse asset estimates toward group/global estimates.
func SelectParameters(observations []ParameterObservation, spec ParameterSelectionSpec) (ParameterArtifact, error) {
	if spec.TrainStart <= 0 || spec.TrainEnd < spec.TrainStart || spec.AvailableAt < spec.TrainEnd || spec.MinIndependentSamples < 2 || spec.PriorSamples < 0 || spec.ConfidencePenalty < 0 || spec.HACLag < 0 || !finiteValues(spec.PriorSamples, spec.ConfidencePenalty) || spec.ManifestID == "" || spec.AlgorithmVersion == "" {
		return ParameterArtifact{}, errors.New("research: invalid parameter training specification")
	}
	rows := slices.Clone(observations)
	sort.SliceStable(rows, func(i, j int) bool {
		if rows[i].EndAt != rows[j].EndAt {
			return rows[i].EndAt < rows[j].EndAt
		}
		if rows[i].BeginAt != rows[j].BeginAt {
			return rows[i].BeginAt < rows[j].BeginAt
		}
		return rows[i].SID < rows[j].SID
	})
	a := ParameterArtifact{ManifestID: spec.ManifestID, AlgorithmVersion: spec.AlgorithmVersion, TrainStart: spec.TrainStart, TrainEnd: spec.TrainEnd, AvailableAt: spec.AvailableAt, ByGroup: map[string]ParameterRecommendation{}, ByAsset: map[int32]ParameterRecommendation{}}
	buckets, err := bucketParameterRows(rows, spec, &a)
	if err != nil {
		return ParameterArtifact{}, err
	}
	a.Scans = len(buckets.global)
	if a.Scans == 0 {
		return ParameterArtifact{}, errors.New("research: no visible parameter scans")
	}
	if spec.Candidates != nil {
		a.Candidates = map[string]map[string]float64{}
		for candidate := range buckets.global {
			params, exists := spec.Candidates[candidate]
			if !exists {
				return ParameterArtifact{}, errors.New("research: parameter candidate not declared")
			}
			for key, value := range params {
				if key == "" || !finiteValues(value) {
					return ParameterArtifact{}, errors.New("research: invalid candidate parameters")
				}
			}
			a.Candidates[candidate] = maps.Clone(params)
		}
	}
	globalEstimates := map[string]ParameterRecommendation{}
	var best *ParameterRecommendation
	for _, name := range sortedKeys(buckets.global) {
		r := estimateParameter(spec, name, "global", buckets.global[name], nil)
		globalEstimates[name] = r
		if r.IndependentSamples >= spec.MinIndependentSamples && (best == nil || r.Score > best.Score) {
			copy := r
			best = &copy
		}
	}
	if best == nil {
		return ParameterArtifact{}, errors.New("research: insufficient independent parameter samples")
	}
	a.Global = *best
	groupEstimates := selectGroupParameters(&a, spec, buckets, globalEstimates)
	selectAssetParameters(&a, spec, buckets, globalEstimates, groupEstimates)
	a.ID = ""
	id, err := hashJSON(a)
	a.ID = id
	return a, err
}

// parameterBuckets groups visible training observations by candidate at the
// global, group and asset scope.
type parameterBuckets struct {
	global     map[string][]ParameterObservation
	groups     map[string]map[string][]ParameterObservation
	assets     map[int32]map[string][]ParameterObservation
	assetGroup map[int32]string
}

// bucketParameterRows validates and buckets rows inside the training window
// and records the latest visible sample end in a.SampleCutoff.
func bucketParameterRows(rows []ParameterObservation, spec ParameterSelectionSpec, a *ParameterArtifact) (parameterBuckets, error) {
	b := parameterBuckets{
		global:     map[string][]ParameterObservation{},
		groups:     map[string]map[string][]ParameterObservation{},
		assets:     map[int32]map[string][]ParameterObservation{},
		assetGroup: map[int32]string{},
	}
	for _, row := range rows {
		if row.BeginAt < spec.TrainStart || row.EndAt > spec.TrainEnd || row.AvailableAt > spec.AvailableAt {
			continue
		}
		if row.SID <= 0 || row.Candidate == "" || row.EndAt <= row.BeginAt || row.AvailableAt < row.EndAt || !finiteValues(row.NetReturn) {
			return parameterBuckets{}, errors.New("research: invalid parameter observation")
		}
		b.global[row.Candidate] = append(b.global[row.Candidate], row)
		if b.groups[row.Group] == nil {
			b.groups[row.Group] = map[string][]ParameterObservation{}
		}
		b.groups[row.Group][row.Candidate] = append(b.groups[row.Group][row.Candidate], row)
		if b.assets[row.SID] == nil {
			b.assets[row.SID] = map[string][]ParameterObservation{}
		}
		b.assets[row.SID][row.Candidate] = append(b.assets[row.SID][row.Candidate], row)
		b.assetGroup[row.SID] = row.Group
		a.SampleCutoff = max(a.SampleCutoff, row.EndAt)
	}
	return b, nil
}

// estimateParameter scores one candidate at one scope, shrinking toward prior
// by independent sample count when a prior is given.
func estimateParameter(spec ParameterSelectionSpec, candidate, scope string, rows []ParameterObservation, prior *ParameterRecommendation) ParameterRecommendation {
	values := make([]float64, len(rows))
	independent, lastEnd := 0, int64(0)
	for i, row := range rows {
		values[i] = row.NetReturn
		if row.BeginAt >= lastEnd {
			independent++
			lastEnd = row.EndAt
		}
	}
	mean, se := 0.0, 0.0
	if len(values) == 1 {
		mean = values[0]
	} else {
		mean, se, _ = HACMean(values, min(spec.HACLag, len(values)-1))
	}
	weight := 1.0
	if prior != nil {
		weight = float64(independent) / (float64(independent) + spec.PriorSamples)
		mean = weight*mean + (1-weight)*prior.Mean
		se = weight*se + (1-weight)*prior.StandardError
	}
	return ParameterRecommendation{Candidate: candidate, Scope: scope, Samples: len(rows), IndependentSamples: independent, Mean: mean, StandardError: se, Score: mean - spec.ConfidencePenalty*se, Shrinkage: weight}
}

// selectGroupParameters fills a.ByGroup and returns every group estimate.
func selectGroupParameters(a *ParameterArtifact, spec ParameterSelectionSpec, b parameterBuckets, globalEstimates map[string]ParameterRecommendation) map[string]map[string]ParameterRecommendation {
	groupEstimates := map[string]map[string]ParameterRecommendation{}
	for _, group := range sortedKeys(b.groups) {
		groupEstimates[group] = map[string]ParameterRecommendation{}
		choice := a.Global
		for _, candidate := range sortedKeys(b.groups[group]) {
			prior := globalEstimates[candidate]
			r := estimateParameter(spec, candidate, "group:"+group, b.groups[group][candidate], &prior)
			groupEstimates[group][candidate] = r
			if r.IndependentSamples >= spec.MinIndependentSamples && (choice.Scope == "global" || r.Score > choice.Score) {
				choice = r
			}
		}
		a.ByGroup[group] = choice
	}
	return groupEstimates
}

// selectAssetParameters fills a.ByAsset, starting each asset from its group choice.
func selectAssetParameters(a *ParameterArtifact, spec ParameterSelectionSpec, b parameterBuckets, globalEstimates map[string]ParameterRecommendation, groupEstimates map[string]map[string]ParameterRecommendation) {
	for sid, candidates := range b.assets {
		choice := a.ByGroup[b.assetGroup[sid]]
		for _, candidate := range sortedKeys(candidates) {
			prior, ok := groupEstimates[b.assetGroup[sid]][candidate]
			if !ok {
				prior = globalEstimates[candidate]
			}
			r := estimateParameter(spec, candidate, "asset", candidates[candidate], &prior)
			if r.IndependentSamples >= spec.MinIndependentSamples && (choice.Scope != "asset" || r.Score > choice.Score) {
				choice = r
			}
		}
		a.ByAsset[sid] = choice
	}
}
func ResolveParameters(artifacts []ParameterArtifact, asof int64, manifest string) (ParameterArtifact, error) {
	var selected *ParameterArtifact
	for _, artifact := range artifacts {
		if artifact.ManifestID != manifest || artifact.AvailableAt > asof || artifact.TrainEnd >= asof {
			continue
		}
		id := artifact.ID
		artifact.ID = ""
		hash, err := hashJSON(artifact)
		if err != nil || id != hash || artifact.AlgorithmVersion == "" || artifact.TrainStart <= 0 || artifact.TrainEnd < artifact.TrainStart || artifact.SampleCutoff < artifact.TrainStart || artifact.Scans < 1 || artifact.Global.Candidate == "" || artifact.SampleCutoff > artifact.TrainEnd || artifact.AvailableAt < artifact.TrainEnd {
			return ParameterArtifact{}, errors.New("research: corrupt parameter artifact")
		}
		artifact.ID = id
		if selected == nil || artifact.AvailableAt > selected.AvailableAt || (artifact.AvailableAt == selected.AvailableAt && artifact.ID > selected.ID) {
			copy := artifact
			selected = &copy
		}
	}
	if selected == nil {
		return ParameterArtifact{}, errors.New("research: no PIT-visible parameter artifact")
	}
	raw, _ := json.Marshal(selected)
	var result ParameterArtifact
	_ = json.Unmarshal(raw, &result)
	return result, nil
}
func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}

type CacheIdentity struct{ ManifestID, AlgorithmVersion, SchemaVersion, UniverseVersion, SourceRevision, Window string }

func (identity CacheIdentity) Key() (string, error) {
	if identity.ManifestID == "" || identity.AlgorithmVersion == "" || identity.SchemaVersion == "" || identity.UniverseVersion == "" || identity.SourceRevision == "" || identity.Window == "" {
		return "", errors.New("research: incomplete cache invalidation identity")
	}
	return hashJSON(identity)
}

type cacheEntry struct {
	key   string
	value []byte
}
type ResearchCache struct {
	sync.Mutex
	maximum, used int
	entries       map[string]*list.Element
	lru           *list.List
}

func NewResearchCache(maximumBytes int) (*ResearchCache, error) {
	if maximumBytes < 1 {
		return nil, errors.New("research: cache byte budget required")
	}
	return &ResearchCache{maximum: maximumBytes, entries: map[string]*list.Element{}, lru: list.New()}, nil
}
func (c *ResearchCache) Put(identity CacheIdentity, value []byte) error {
	key, err := identity.Key()
	if err != nil {
		return err
	}
	c.Lock()
	defer c.Unlock()
	if len(value)+len(key) > c.maximum {
		return errors.New("research: cache value exceeds budget")
	}
	if entry := c.entries[key]; entry != nil {
		old := entry.Value.(cacheEntry)
		c.used -= len(old.value) + len(old.key)
		c.lru.Remove(entry)
		delete(c.entries, key)
	}
	for c.used+len(value)+len(key) > c.maximum {
		entry := c.lru.Back()
		old := entry.Value.(cacheEntry)
		c.used -= len(old.value) + len(old.key)
		delete(c.entries, old.key)
		c.lru.Remove(entry)
	}
	c.entries[key] = c.lru.PushFront(cacheEntry{key, bytes.Clone(value)})
	c.used += len(value) + len(key)
	return nil
}
func (c *ResearchCache) Get(identity CacheIdentity) ([]byte, bool) {
	key, err := identity.Key()
	if err != nil {
		return nil, false
	}
	c.Lock()
	defer c.Unlock()
	entry := c.entries[key]
	if entry == nil {
		return nil, false
	}
	c.lru.MoveToFront(entry)
	return bytes.Clone(entry.Value.(cacheEntry).value), true
}
func (c *ResearchCache) Bytes() int { c.Lock(); defer c.Unlock(); return c.used }
