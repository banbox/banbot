package fportfolio

import (
	"reflect"
	"testing"

	fcore "github.com/banbox/banbot/factor/core"
	"github.com/banbox/banbot/factor/core/coretest"
)

func TestReferenceStatisticsApplyToDisjointInvestablePortfolio(t *testing.T) {
	plan, err := fcore.New().Add("score", fcore.ZScore(fcore.Field("prices", "close", "1h"))).Compile()
	if err != nil {
		t.Fatal(err)
	}
	values := map[int32]map[string]any{1: {"close": 10.0}, 2: {"close": 20.0}, 3: {"close": 30.0}, 4: {"close": 40.0}}
	session, _ := fcore.NewSession(plan)
	frame, err := session.Evaluate(coretest.ReferencePoolSnapshot(t, 1000, values, []int32{3, 4}))
	if err != nil {
		t.Fatal(err)
	}
	_, _, portfolioSpec := portfolioFixture()
	portfolioSpec.SnapshotID, portfolioSpec.FactorPlanHash, portfolioSpec.DecisionTime, portfolioSpec.UniverseVersion = frame.SnapshotID, frame.PlanHash, frame.DecisionTime, "universe-v1"
	portfolio, diagnostics, err := TopBottomK(frame, "score", fcore.Universe{Version: "universe-v1", Investable: []int32{1, 2}, Tradable: []int32{1, 2}}, portfolioSpec, 1)
	if err != nil || portfolio == nil || len(diagnostics) != 0 || !reflect.DeepEqual(portfolio.Targets(), map[int32]float64{1: -.5, 2: .5}) {
		t.Fatalf("disjoint portfolio: %v %v %v", portfolio, diagnostics, err)
	}
}
