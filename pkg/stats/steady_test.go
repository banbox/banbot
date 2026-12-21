package stats

import (
	"encoding/json"
	"math"
	"os"
	"testing"
)

// The cases are the output of the reference implementation the score was selected with.
func TestCalcSteadyScoreReference(t *testing.T) {
	raw, err := os.ReadFile("testdata/steady_cases.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Name                                          string
		Equity                                        []float64
		Score, R, Consistency, MaxDrawdown, LogReturn float64
	}
	if err = json.Unmarshal(raw, &cases); err != nil || len(cases) < 8 {
		t.Fatalf("cases: %v (%d)", err, len(cases))
	}
	near := func(a, b float64) bool { return math.Abs(a-b) <= 1e-9*max(1, math.Abs(b)) }
	for _, c := range cases {
		p, ok := CalcSteadyParts(c.Equity, -1)
		if !ok {
			t.Fatalf("%s: not ok", c.Name)
		}
		if !near(p.R, c.R) || !near(p.Consistency, c.Consistency) || !near(p.MaxDrawdown, c.MaxDrawdown) || !near(p.LogReturn, c.LogReturn) {
			t.Errorf("%s: parts %+v, want r %v consistency %v mdd %v logret %v", c.Name, p, c.R, c.Consistency, c.MaxDrawdown, c.LogReturn)
		}
		if got, _ := CalcSteadyScore(c.Equity); !near(got, c.Score) {
			t.Errorf("%s: score %v, want %v", c.Name, got, c.Score)
		}
	}
}

func TestCalcSteadyScoreProperties(t *testing.T) {
	line := func(n int, step float64) []float64 {
		out := make([]float64, n)
		for i := range out {
			out[i] = 100 * math.Exp(step*float64(i)+0.002*math.Sin(float64(i)))
		}
		return out
	}
	base, _ := CalcSteadyScore(line(400, 0.001))
	if base <= 0.8 || base >= 1 {
		t.Fatalf("a steady rise scores %v, want (0.8, 1)", base)
	}
	// the size of the return is not part of the score
	if big, _ := CalcSteadyScore(line(400, 0.004)); big < base {
		t.Errorf("a larger steady return scores %v below %v", big, base)
	}
	// a drawdown measured on a finer curve lowers the score by (1-dd)^2
	with, ok := CalcSteadyScoreWith(line(400, 0.001), 0.5)
	if p, _ := CalcSteadyParts(line(400, 0.001), -1); !ok || math.Abs(with/base-0.25/math.Pow(1-p.MaxDrawdown, 2)) > 1e-9 {
		t.Errorf("score with a 50%% drawdown is %v of %v", with, base)
	}
	// a flat curve and a falling one
	flat := make([]float64, 50)
	for i := range flat {
		flat[i] = 100
	}
	if got, ok := CalcSteadyScore(flat); !ok || got != 0 {
		t.Errorf("flat curve: %v %v", got, ok)
	}
	fall := line(200, -0.001)
	if got, _ := CalcSteadyScore(fall); math.Abs(got-math.Log(fall[199]/fall[0])) > 1e-12 {
		t.Errorf("falling curve scores %v, want its log return", got)
	}
	for name, bad := range map[string][]float64{
		"short": line(SteadyBlocks, 0.001), "zero start": append([]float64{0}, line(30, 0.001)...),
		"nan": append(line(30, 0.001), math.NaN()), "inf": append(line(30, 0.001), math.Inf(1)),
	} {
		if _, ok := CalcSteadyScore(bad); ok {
			t.Errorf("%s curve is accepted", name)
		}
	}
	if _, ok := CalcSteadyScoreWith(line(50, 0.001), -0.1); ok {
		t.Error("a negative drawdown is accepted")
	}
}
