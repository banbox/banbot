package runner

import (
	"encoding/json"
	"maps"
	"slices"

	"github.com/banbox/banbot/factor/expr"
	finputs "github.com/banbox/banbot/factor/inputs"
	"github.com/banbox/banbot/factor/research"
)

// CloneConfig freezes owned configuration containers without normalization.
// All lists retain their order, duplicates and nil/empty distinction.
// Plan, ComputationGroup, PortfolioBuilder, HistoricalInput, ObserveBatch and
// the internal replay timeline are borrowed handles, retained by identity.
// Decimal fields are immutable values. No borrowed resource is read or closed.
// JSON validation rejects NaN/Inf without decoding values or losing fields excluded from
// serialization.
func CloneConfig(c Config) (Config, error) {
	if _, err := json.Marshal(c); err != nil {
		return Config{}, err
	}
	c.InputConfig = c.InputConfig.clone()
	c.DecisionConfig = c.DecisionConfig.clone()
	c.AccountConfig = c.AccountConfig.clone()
	c.OutputConfig = c.OutputConfig.clone()
	return c, nil
}

func (in InputConfig) clone() InputConfig {
	in.Chunks = slices.Clone(in.Chunks)
	// CloneSnapshotSpec canonicalizes universe lists, which belongs to snapshot
	// evaluation rather than this configuration ownership boundary.
	in.Snapshot.Universe.Investable = slices.Clone(in.Snapshot.Universe.Investable)
	in.Snapshot.Universe.Reference = slices.Clone(in.Snapshot.Universe.Reference)
	in.Snapshot.Universe.Tradable = slices.Clone(in.Snapshot.Universe.Tradable)
	in.Snapshot.Universe.Evaluation = slices.Clone(in.Snapshot.Universe.Evaluation)
	in.Snapshot.Universe.Tracked = slices.Clone(in.Snapshot.Universe.Tracked)
	in.Snapshot.SIDMap = maps.Clone(in.Snapshot.SIDMap)
	in.Snapshot.Schemas = maps.Clone(in.Snapshot.Schemas)
	in.Snapshot.SourceVersions = maps.Clone(in.Snapshot.SourceVersions)
	in.RollingUniverse = finputs.CloneRollingUniverseConfig(in.RollingUniverse)
	return in
}

func (d DecisionConfig) clone() DecisionConfig {
	if d.Expressions != nil {
		spec := expr.CloneSpec(*d.Expressions)
		d.Expressions = &spec
	}
	d.Combo = research.CloneComboSpec(d.Combo)
	if d.Screen != nil {
		s := *d.Screen
		s.Steps = slices.Clone(s.Steps)
		if s.Rank != nil {
			rank := *s.Rank
			s.Rank = &rank
		}
		d.Screen = &s
	}
	return d
}

func (a AccountConfig) clone() AccountConfig {
	a.Execution.Instruments = maps.Clone(a.Execution.Instruments)
	for sid, i := range a.Execution.Instruments {
		if i.Option != nil {
			option := *i.Option
			i.Option = &option
			a.Execution.Instruments[sid] = i
		}
	}
	return a
}

func (o OutputConfig) clone() OutputConfig {
	o.Manifest = research.CloneManifestSpec(o.Manifest)
	o.ResearchLags = slices.Clone(o.ResearchLags)
	if o.ResearchGroup != nil {
		g := *o.ResearchGroup
		o.ResearchGroup = &g
	}
	return o
}
