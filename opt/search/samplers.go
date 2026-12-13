package search

import (
	"errors"
	"fmt"
	"math"
	"math/rand"

	"github.com/anyongjin/go-bayesopt"
	"github.com/banbox/banbot/internal/defs"
	"github.com/c-bata/goptuna"
	"github.com/c-bata/goptuna/cmaes"
	"github.com/c-bata/goptuna/tpe"
)

func init() {
	RegisterSampler("bayes", newBayes)
	RegisterSampler("random", goptunaFactory(func(seed int64) (goptuna.Sampler, goptuna.RelativeSampler) {
		return goptuna.NewRandomSampler(goptuna.RandomSamplerOptionSeed(seed)), nil
	}))
	RegisterSampler("cmaes", goptunaFactory(func(seed int64) (goptuna.Sampler, goptuna.RelativeSampler) {
		return goptuna.NewRandomSampler(goptuna.RandomSamplerOptionSeed(seed)), cmaes.NewSampler(cmaes.SamplerOptionSeed(seed))
	}))
	RegisterSampler("ipop-cmaes", goptunaFactory(func(seed int64) (goptuna.Sampler, goptuna.RelativeSampler) {
		return goptuna.NewRandomSampler(goptuna.RandomSamplerOptionSeed(seed)),
			cmaes.NewSampler(cmaes.SamplerOptionSeed(seed), cmaes.SamplerOptionIPop(2))
	}))
	RegisterSampler("bipop-cmaes", goptunaFactory(func(seed int64) (goptuna.Sampler, goptuna.RelativeSampler) {
		return goptuna.NewRandomSampler(goptuna.RandomSamplerOptionSeed(seed)),
			cmaes.NewSampler(cmaes.SamplerOptionSeed(seed), cmaes.SamplerOptionBIPop(2))
	}))
	RegisterSampler("tpe", goptunaFactory(func(seed int64) (goptuna.Sampler, goptuna.RelativeSampler) {
		return tpe.NewSampler(tpe.SamplerOptionSeed(seed)), nil
	}))
	RegisterSampler("grid", newGrid)
}

// ---- grid ----

type gridSampler struct {
	points []map[string]float64
	next   int
}

func newGrid(spec Spec) (Sampler, error) {
	if len(spec.Points) == 0 {
		return nil, errors.New("grid requires explicit points")
	}
	return &gridSampler{points: spec.Points}, nil
}

// GridPoints expands explicit per-parameter values into the cartesian product, the last parameter (in the order of
// names) varying fastest.
func GridPoints(names []string, values map[string][]float64) []map[string]float64 {
	count := 1
	for _, name := range names {
		count *= len(values[name])
	}
	points := make([]map[string]float64, 0, count)
	for i := 0; i < count; i++ {
		index := i
		point := make(map[string]float64, len(names))
		for j := len(names) - 1; j >= 0; j-- {
			vals := values[names[j]]
			point[names[j]] = vals[index%len(vals)]
			index /= len(vals)
		}
		points = append(points, point)
	}
	return points
}

func (g *gridSampler) Ask(n int) []Trial {
	var out []Trial
	for len(out) < n && g.next < len(g.points) {
		out = append(out, Trial{Number: g.next, Params: g.points[g.next]})
		g.next++
	}
	return out
}

func (g *gridSampler) Tell([]Result) {}

// ---- goptuna family ----

type goptunaSampler struct {
	study  *goptuna.Study
	params []*defs.Axis
	rounds int
	asked  int
	ids    map[int]int // trial number -> goptuna trial id
}

func goptunaFactory(build func(seed int64) (goptuna.Sampler, goptuna.RelativeSampler)) Factory {
	return func(spec Spec) (Sampler, error) {
		sampler, relative := build(spec.Seed)
		options := []goptuna.StudyOption{goptuna.StudyOptionSampler(sampler)}
		if relative != nil {
			options = append(options, goptuna.StudyOptionRelativeSampler(relative))
		}
		study, err := goptuna.CreateStudy("optimize", options...)
		if err != nil {
			return nil, err
		}
		axes, err := spec.Schema.Axes()
		if err != nil {
			return nil, err
		}
		return &goptunaSampler{study: study, params: axes, rounds: spec.Rounds, ids: map[int]int{}}, nil
	}
}

func (g *goptunaSampler) Ask(n int) []Trial {
	var out []Trial
	for len(out) < n && g.asked < g.rounds {
		id, err := g.study.Storage.CreateNewTrial(g.study.ID)
		if err != nil {
			g.asked = g.rounds
			break
		}
		trial := goptuna.Trial{Study: g.study, ID: id}
		if err := trial.CallRelativeSampler(); err != nil {
			g.asked = g.rounds
			break
		}
		params := make(map[string]float64, len(g.params))
		for _, p := range g.params {
			minVal, maxVal := p.Space()
			var val float64
			for i := 0; i < 100; i++ {
				val, _ = trial.SuggestFloat(p.Name, minVal, maxVal)
				var valid bool
				if val, valid = p.Regular(val); valid {
					break
				}
			}
			params[p.Name] = val
		}
		g.ids[g.asked] = id
		out = append(out, Trial{Number: g.asked, Params: params})
		g.asked++
	}
	return out
}

func (g *goptunaSampler) Tell(results []Result) {
	for _, r := range results {
		id, ok := g.ids[r.Number]
		if !ok {
			continue
		}
		delete(g.ids, r.Number)
		if r.Failed {
			_ = g.study.Storage.SetTrialState(id, goptuna.TrialStateFail)
			continue
		}
		_ = g.study.Storage.SetTrialValue(id, r.Loss)
		_ = g.study.Storage.SetTrialState(id, goptuna.TrialStateComplete)
	}
}

// ---- bayes ----

// seededParam is a uniform bayesopt parameter that draws from its own random source, so the exploration of the
// optimizer follows the seed instead of the process-wide generator.
type seededParam struct {
	name     string
	min, max float64
	rng      *rand.Rand
}

func (p seededParam) GetName() string { return p.name }
func (p seededParam) GetMax() float64 { return p.max }
func (p seededParam) GetMin() float64 { return p.min }
func (p seededParam) Sample() float64 { return p.rng.Float64()*(p.max-p.min) + p.min }

type bayesSampler struct {
	opt       *bayesopt.Optimizer
	space     []*defs.Axis
	bayes     []bayesopt.Param
	rng       *rand.Rand
	rounds    int
	randomN   int
	asked     int
	told      int
	exhausted bool
	points    map[int]map[bayesopt.Param]float64
}

func newBayes(spec Spec) (Sampler, error) {
	rng := rand.New(rand.NewSource(spec.Seed))
	axes, err := spec.Schema.Axes()
	if err != nil {
		return nil, err
	}
	params := make([]bayesopt.Param, 0, len(axes))
	for _, p := range axes {
		minVal, maxVal := p.Space()
		// the exploration of the model draws from a source of its own, derived from the seed
		params = append(params, seededParam{name: p.Name, min: minVal, max: maxVal, rng: rand.New(rand.NewSource(rng.Int63()))})
	}
	randomN := spec.Rounds / 2
	opt := bayesopt.New(params,
		bayesopt.WithParallel(1),
		bayesopt.WithRounds(spec.Rounds-randomN),
		bayesopt.WithRandomRounds(0),
	)
	return &bayesSampler{opt: opt, space: axes, bayes: params, rng: rng, rounds: spec.Rounds, randomN: randomN,
		points: map[int]map[bayesopt.Param]float64{}}, nil
}

func (b *bayesSampler) Ask(n int) []Trial {
	var out []Trial
	for len(out) < n && b.asked < b.rounds && !b.exhausted {
		var point map[bayesopt.Param]float64
		if b.asked < b.randomN {
			point = make(map[bayesopt.Param]float64, len(b.bayes))
			for _, p := range b.bayes {
				point[p] = p.Sample()
			}
		} else {
			if b.told < b.asked {
				// the model needs every earlier result before it proposes the next point
				break
			}
			next, _, err := b.opt.Next()
			if err != nil || next == nil {
				b.exhausted = true
				break
			}
			point = next
		}
		params := make(map[string]float64, len(b.bayes))
		for p, v := range point {
			params[p.GetName()] = v
		}
		for _, p := range b.space {
			params[p.Name], _ = p.Regular(params[p.Name])
		}
		b.points[b.asked] = point
		out = append(out, Trial{Number: b.asked, Params: params})
		b.asked++
	}
	return out
}

func (b *bayesSampler) Tell(results []Result) {
	for _, r := range results {
		point := b.points[r.Number]
		delete(b.points, r.Number)
		b.told++
		if r.Failed || point == nil || math.IsNaN(r.Loss) {
			continue
		}
		b.opt.Log(point, r.Loss)
	}
}

// ExplorationErr is the reason the model stopped proposing points early, if it did.
func (b *bayesSampler) ExplorationErr() error { return b.opt.ExplorationErr() }

var _ = fmt.Sprintf
