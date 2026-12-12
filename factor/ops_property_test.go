package factor

import (
	"fmt"
	"math"
	"math/rand"
	"testing"
)

// propertyNode builds a valid node for any registered technical or window operator with sample parameters.
func propertyNode(def OpDef, fields []*Node) *Node {
	var n *Node
	inputs := fields[:def.Arity]
	if def.Kind == OpTechnical {
		n = technicalNode(def.Name, inputs...)
	} else {
		n = node(def.Name, TS, inputs...)
	}
	period := float64(max(def.MinPeriod, 6))
	for _, p := range def.Params {
		switch p.Name {
		case "period":
			n.Spec.Parameters[p.Name] = period
		case "fast":
			n.Spec.Parameters[p.Name] = 3
			if def.Name == "kama-by" {
				n.Spec.Parameters[p.Name] = 2
			}
		case "slow":
			n.Spec.Parameters[p.Name] = 10
		case "signal", "cycle":
			n.Spec.Parameters[p.Name] = 4
		case "ddof":
			n.Spec.Parameters[p.Name] = 1
		case "offset":
			n.Spec.Parameters[p.Name] = 0.85
		case "sigma":
			n.Spec.Parameters[p.Name] = 6
		case "start", "inc":
			n.Spec.Parameters[p.Name] = 0.02
		case "max":
			n.Spec.Parameters[p.Name] = 0.2
		case "process_noise":
			n.Spec.Parameters[p.Name] = 0.05
		case "meas_noise":
			n.Spec.Parameters[p.Name] = 0.5
		default: // std_up, std_down, mult
			n.Spec.Parameters[p.Name] = 2
		}
	}
	return n
}

func randomOHLCV(rng *rand.Rand, length int, gapRate float64) []map[string]any {
	rows := make([]map[string]any, length)
	price := 100.0
	for i := range rows {
		price *= 1 + 0.02*rng.NormFloat64()
		spread := 0.002 + 0.01*rng.Float64()
		volume := 10 + 90*rng.Float64()
		row := map[string]any{
			"open": price * (1 + 0.5*spread*rng.NormFloat64()), "high": price * (1 + spread), "low": price * (1 - spread),
			"close": price, "volume": volume, "buy_volume": volume * rng.Float64(),
		}
		for field := range row {
			switch r := rng.Float64(); {
			case r < gapRate:
				row[field] = nil
			case r < 1.5*gapRate:
				row[field] = math.NaN()
			}
		}
		rows[i] = row
	}
	return rows
}

// TestOperatorPropertyBatchEqualsIncremental checks every registered technical and window operator on random
// series with gaps: the vectorized Batch kernel, the Step replay (the default Batch) and the incremental Session
// must agree, and the replay must match the Session exactly.
func TestOperatorPropertyBatchEqualsIncremental(t *testing.T) {
	names := []string{"close", "high", "low", "volume", "open", "buy_volume"}
	fields := make([]*Node, 4)
	for i := range fields {
		fields[i] = Field("prices", names[i], "1h")
	}
	covered := 0
	for _, name := range Operators() {
		def, _ := LookupOp(name)
		if def.Kind != OpTechnical && def.Kind != OpWindow {
			continue
		}
		covered++
		t.Run(name, func(t *testing.T) {
			for seed := int64(1); seed <= 3; seed++ {
				rng := rand.New(rand.NewSource(seed*7919 + int64(len(name))))
				gap := []float64{0, 0.06, 0.2}[seed-1]
				plan, err := Compile(map[string]*Node{"v": propertyNode(def, fields)})
				if err != nil {
					t.Fatal(err)
				}
				length := 90
				series := [2][]map[string]any{randomOHLCV(rng, length, gap), randomOHLCV(rng, length, gap)}
				snaps := make([]*Snapshot, length)
				for i := range snaps {
					snaps[i] = testSnapshot(t, int64(i+1)*1000, map[int32]map[string]any{1: series[0][i], 2: series[1][i]})
				}
				vectorized, err := plan.Batch(snaps, length)
				if err != nil {
					t.Fatal(err)
				}
				replayPlan := *plan
				replayPlan.nodes = append([]compiledNode(nil), plan.nodes...)
				for i := range replayPlan.nodes {
					replayPlan.nodes[i].batch = nil
				}
				replayed, err := replayPlan.Batch(snaps, length)
				if err != nil {
					t.Fatal(err)
				}
				session, err := NewSession(plan)
				if err != nil {
					t.Fatal(err)
				}
				for i, snap := range snaps {
					frame, err := session.Evaluate(snap)
					if err != nil {
						t.Fatal(err)
					}
					for sid := int32(1); sid <= 2; sid++ {
						where := fmt.Sprintf("%s/seed%d/t%d/sid%d", name, seed, i, sid)
						compareNumeric(t, frame.Values["v"][sid], vectorized[i].Values["v"][sid], "batch "+where)
						compareNumeric(t, frame.Values["v"][sid], replayed[i].Values["v"][sid], "replay "+where)
					}
				}
			}
		})
	}
	if covered < 60 {
		t.Fatalf("only %d technical/window operators registered", covered)
	}
}

// TestReplayIsTheDefaultBatch registers an operator with a Step kernel only and checks Batch uses its replay.
func TestReplayIsTheDefaultBatch(t *testing.T) {
	sma, _ := LookupOp("sma")
	def := OpDef{Name: "test-step-only", Kind: OpTechnical, Family: "test", Arity: 1, Params: periodParams, MinPeriod: 1, Step: sma.Step}
	RegisterOp(def)
	n := periodIndicator("test-step-only", 4, Field("prices", "close", "1h"))
	plan, err := Compile(map[string]*Node{"v": n})
	if err != nil {
		t.Fatal(err)
	}
	if plan.nodes[len(plan.nodes)-1].batch != nil {
		t.Fatal("step-only operator unexpectedly has a Batch kernel")
	}
	rng := rand.New(rand.NewSource(3))
	rows := randomOHLCV(rng, 40, 0.1)
	snaps := make([]*Snapshot, len(rows))
	for i := range snaps {
		snaps[i] = testSnapshot(t, int64(i+1)*1000, map[int32]map[string]any{1: rows[i]})
	}
	got, err := plan.Batch(snaps, len(snaps))
	if err != nil {
		t.Fatal(err)
	}
	ref, err := Compile(map[string]*Node{"v": SMA(Field("prices", "close", "1h"), 4)})
	if err != nil {
		t.Fatal(err)
	}
	want, err := ref.Batch(snaps, len(snaps))
	if err != nil {
		t.Fatal(err)
	}
	for i := range snaps {
		compareNumeric(t, want[i].Values["v"][1], got[i].Values["v"][1], fmt.Sprintf("t%d", i))
	}
}
