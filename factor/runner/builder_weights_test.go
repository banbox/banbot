package runner

import (
	"context"
	"math"
	"testing"

	fcore "github.com/banbox/banbot/factor/core"
	fportfolio "github.com/banbox/banbot/factor/portfolio"
	"github.com/banbox/banbot/factor/research"
)

func customWeightsBuilder(t *testing.T) PortfolioBuilder {
	return func(_ fcore.Frame, _ fcore.Universe, spec fportfolio.PortfolioSpec, _ research.PortfolioDefinition) (*fportfolio.TargetPortfolio, []fportfolio.Diagnostic, error) {
		p, err := fportfolio.NewTargetPortfolio(spec, map[int32]float64{1: 0.5, 2: -1.0 / 3, 3: -1.0 / 6})
		return p, nil, err
	}
}

// A custom builder's weights (a 3:2:1 basket, a pair's hedge ratio) are what the lifecycle policy trades unless the
// user configured an allocation of their own: the default allocation ResolvePolicy writes is not that.
func TestLifecyclePolicyKeepsCustomBuilderWeights(t *testing.T) {
	for _, tc := range []struct {
		name     string
		explicit bool
		want     map[int32]float64
	}{
		{"default allocation keeps builder weights", false, map[int32]float64{1: 0.5, 2: -1.0 / 3, 3: -1.0 / 6}},
		{"explicit equal allocation is applied", true, map[int32]float64{1: 0.5, 2: -0.25, 3: -0.25}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := ArchiveConfig(t, false)
			rg := NewDefaultRegistry()
			if err := rg.RegisterPortfolioBuilder("basket-weights-v1", customWeightsBuilder(t)); err != nil {
				t.Fatal(err)
			}
			c.Registry = rg
			c.Manifest.Portfolio.Builder = "basket-weights-v1"
			c.Manifest.Portfolio.Policy = "lifecycle-v1"
			c.Manifest.Portfolio.K = 0
			if tc.explicit {
				c.Manifest.Portfolio.Allocation = &fportfolio.AllocationConfig{Method: "equal"}
			}
			out := &Capture{Targets: map[int64]map[int32]float64{}}
			if _, err := Run(context.Background(), c, nil, out); err != nil {
				t.Fatal(err)
			}
			if len(out.Targets) == 0 {
				t.Fatal("no targets")
			}
			for ts, got := range out.Targets {
				for sid, w := range tc.want {
					if math.Abs(got[sid]-w) > 1e-9 {
						t.Fatalf("t=%d sid %d weight %v want %v (all %v)", ts, sid, got[sid], w, got)
					}
				}
				break
			}
		})
	}
}
