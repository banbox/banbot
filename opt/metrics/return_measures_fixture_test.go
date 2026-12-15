package metrics

import (
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/pkg/stats"
)

// The shared fixture web/ui/src/lib/results/return-stats.test.mjs asserts too: return series with the measures
// MeasuresByReturns / AnnualReturnOf give for them. The web UI recomputes only what it must (rolling Sharpe over a
// window of the returned series, the information ratio of the active returns); this fixture pins that arithmetic
// to the Go code. Regenerate with
//
//	UPDATE_RETURN_MEASURES_FIXTURE=1 go test ./opt/metrics -run TestReturnMeasuresFixture
//
// and commit the diff together with the UI change that needs it.
const returnMeasuresFixturePath = "testdata/return_measures.json"

// FixtureAnnualReturn is the AnnualReturn of a case as detail.json writes it (annualReturnPct, annualReturnDays,
// annualReturnMethod, annualReturnReason).
type fixtureAnnualReturn struct {
	Pct    *float64 `json:"pct"` // percent; null with Reason
	Days   int      `json:"days"`
	Method string   `json:"method"`
	Reason string   `json:"reason"`
}

type fixtureCase struct {
	Name       string    `json:"name"`
	Note       string    `json:"note"`
	AnnualDays float64   `json:"annualDays"`
	Returns    []float64 `json:"returns"` // observation-day returns as fractions, oldest first
	// Expected values of MeasuresByReturns(returns, annualDays).
	Sharpe  float64 `json:"sharpe"`
	Sortino float64 `json:"sortino"`
	// SortinoInfinite is set instead of Sortino when no return is negative (the backend reports +Inf).
	SortinoInfinite bool                `json:"sortinoInfinite,omitempty"`
	AnnualReturn    fixtureAnnualReturn `json:"annualReturn"`
	// Rolling30 is MeasuresByReturns(returns[i-29:i+1]).Sharpe for every i >= 29, the rolling Sharpe series.
	Rolling30 []float64 `json:"rolling30"`
	// Benchmark returns of the same length; Active = Returns - Benchmark. InformationRatio is the Sharpe of
	// Active and TrackingError its population deviation times sqrt(periods) (fractions), both on annualDays.
	Benchmark        []float64 `json:"benchmark,omitempty"`
	InformationRatio *float64  `json:"informationRatio,omitempty"`
	TrackingError    *float64  `json:"trackingError,omitempty"`
}

type fixtureFile struct {
	Comment string        `json:"comment"`
	Cases   []fixtureCase `json:"cases"`
}

// lcg is a fixed pseudo random sequence (not math/rand: its stream may change between Go versions).
type lcg uint64

func (l *lcg) unit() float64 {
	*l = *l*6364136223846793005 + 1442695040888963407
	return float64(uint64(*l)>>11) / float64(1<<53)
}

// series draws n returns around drift with the given spread.
func (l *lcg) series(n int, drift, spread float64) []float64 {
	out := make([]float64, n)
	for i := range out {
		out[i] = drift + spread*(l.unit()*2-1)
	}
	return out
}

func fixtureInputs() []fixtureCase {
	r := lcg(20260101)
	cases := []fixtureCase{
		{Name: "crypto_365", Note: "24x7 market, 365 observation days a year", AnnualDays: 365, Returns: r.series(120, 0.0008, 0.02)},
		{Name: "a_share_242", Note: "A-share calendar", AnnualDays: 242, Returns: r.series(90, 0.0005, 0.015)},
		{Name: "us_252", Note: "US equities calendar", AnnualDays: 252, Returns: r.series(75, 0.0004, 0.01)},
		{Name: "fractional_annual_days", Note: "annualDays 242.7: Sharpe annualises with round(242.7)=243, the annual return with 242.7", AnnualDays: 242.7, Returns: r.series(60, 0.0006, 0.012)},
		{Name: "thirty_days", Note: "exactly MinAnnualReturnDays observations", AnnualDays: 365, Returns: r.series(30, 0.001, 0.02)},
		{Name: "too_short", Note: "fewer than 30 observation days: no annual return", AnnualDays: 365, Returns: r.series(20, 0.001, 0.02)},
		{Name: "total_loss", Note: "a -100% day: the equity cannot compound from zero", AnnualDays: 365, Returns: append(r.series(34, 0.0, 0.01), -1, 0)},
		{Name: "no_negative_day", Note: "no losing day: Sortino is +Inf", AnnualDays: 365, Returns: r.series(40, 0.01, 0.005)},
		{Name: "flat", Note: "zero deviation: Sharpe 0", AnnualDays: 365, Returns: make([]float64, 45)},
		{Name: "empty", Note: "no observation", AnnualDays: 365, Returns: []float64{}},
		{Name: "single_period_year", Note: "annualDays 1: no Sharpe annualisation", AnnualDays: 1, Returns: r.series(35, 0.002, 0.03)},
	}
	for i := range cases {
		if cases[i].Name == "crypto_365" || cases[i].Name == "a_share_242" || cases[i].Name == "fractional_annual_days" {
			cases[i].Benchmark = r.series(len(cases[i].Returns), 0.0003, 0.015)
		}
	}
	return cases
}

func fixtureExpected(c fixtureCase) fixtureCase {
	m, err := MeasuresByReturns(c.Returns, c.AnnualDays)
	if err != nil {
		panic(err)
	}
	c.Sharpe = m.Sharpe
	if math.IsInf(m.Sortino, 1) {
		c.SortinoInfinite = true
	} else {
		c.Sortino = m.Sortino
	}
	a := m.AnnualReturn
	c.AnnualReturn = fixtureAnnualReturn{Pct: a.Pct(), Days: a.Days, Method: a.Method, Reason: a.Reason}
	c.Rolling30 = []float64{}
	for i := 29; i < len(c.Returns); i++ {
		w, err := MeasuresByReturns(c.Returns[i-29:i+1], c.AnnualDays)
		if err != nil {
			panic(err)
		}
		c.Rolling30 = append(c.Rolling30, w.Sharpe)
	}
	if len(c.Benchmark) > 0 {
		active := make([]float64, len(c.Returns))
		for i := range active {
			active[i] = c.Returns[i] - c.Benchmark[i]
		}
		am, err := MeasuresByReturns(active, c.AnnualDays)
		if err != nil {
			panic(err)
		}
		dev, err := stats.DecStdDev(stats.FloatsToDecArr(active))
		if err != nil {
			panic(err)
		}
		f, _ := dev.Float64()
		te := f * math.Sqrt(float64(FactorPeriods(c.AnnualDays)))
		ir := am.Sharpe
		c.InformationRatio, c.TrackingError = &ir, &te
	}
	return c
}

func TestReturnMeasuresFixture(t *testing.T) {
	inputs := fixtureInputs()
	if os.Getenv("UPDATE_RETURN_MEASURES_FIXTURE") == "1" {
		file := fixtureFile{Comment: "Generated by opt/metrics TestReturnMeasuresFixture (UPDATE_RETURN_MEASURES_FIXTURE=1); asserted by web/ui/src/lib/results/return-stats.test.mjs. Returns are fractions, annualReturn.pct and informationRatio/trackingError as the Go code computes them."}
		for _, c := range inputs {
			file.Cases = append(file.Cases, fixtureExpected(c))
		}
		raw, err := json.MarshalIndent(file, "", " ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(returnMeasuresFixturePath, append(raw, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	raw, err := os.ReadFile(filepath.FromSlash(returnMeasuresFixturePath))
	if err != nil {
		t.Fatal(err)
	}
	var file fixtureFile
	if err := json.Unmarshal(raw, &file); err != nil {
		t.Fatal(err)
	}
	if len(file.Cases) != len(inputs) {
		t.Fatalf("fixture has %d cases, the generator %d: regenerate", len(file.Cases), len(inputs))
	}
	for _, got := range file.Cases {
		t.Run(got.Name, func(t *testing.T) {
			want := fixtureExpected(got) // recomputed from the stored returns, annualDays and benchmark
			same := func(name string, a, b float64) {
				if math.Abs(a-b) > 1e-12*math.Max(1, math.Abs(b)) {
					t.Errorf("%s = %v, want %v", name, a, b)
				}
			}
			same("sharpe", got.Sharpe, want.Sharpe)
			same("sortino", got.Sortino, want.Sortino)
			if got.SortinoInfinite != want.SortinoInfinite {
				t.Errorf("sortinoInfinite = %v, want %v", got.SortinoInfinite, want.SortinoInfinite)
			}
			if got.AnnualReturn.Reason != want.AnnualReturn.Reason || got.AnnualReturn.Days != want.AnnualReturn.Days ||
				got.AnnualReturn.Method != want.AnnualReturn.Method || (got.AnnualReturn.Pct == nil) != (want.AnnualReturn.Pct == nil) {
				t.Errorf("annualReturn = %+v, want %+v", got.AnnualReturn, want.AnnualReturn)
			} else if want.AnnualReturn.Pct != nil {
				same("annualReturn.pct", *got.AnnualReturn.Pct, *want.AnnualReturn.Pct)
			}
			if len(got.Rolling30) != len(want.Rolling30) {
				t.Fatalf("rolling30 has %d values, want %d", len(got.Rolling30), len(want.Rolling30))
			}
			for i := range want.Rolling30 {
				same("rolling30", got.Rolling30[i], want.Rolling30[i])
			}
			if (got.InformationRatio == nil) != (want.InformationRatio == nil) {
				t.Fatalf("informationRatio presence differs")
			}
			if want.InformationRatio != nil {
				same("informationRatio", *got.InformationRatio, *want.InformationRatio)
				same("trackingError", *got.TrackingError, *want.TrackingError)
			}
		})
	}
}

// The facts the fixture is built to show, independent of the stored numbers.
func TestReturnMeasuresFixtureConventions(t *testing.T) {
	byName := map[string]fixtureCase{}
	for _, c := range fixtureInputs() {
		byName[c.Name] = fixtureExpected(c)
	}
	if c := byName["too_short"]; c.AnnualReturn.Pct != nil || c.AnnualReturn.Reason != AnnualReasonTooShort {
		t.Errorf("too_short: %+v", c.AnnualReturn)
	}
	if c := byName["thirty_days"]; c.AnnualReturn.Pct == nil {
		t.Errorf("thirty_days has no annual return: %+v", c.AnnualReturn)
	}
	if c := byName["total_loss"]; c.AnnualReturn.Reason != AnnualReasonTotalLoss {
		t.Errorf("total_loss: %+v", c.AnnualReturn)
	}
	if c := byName["flat"]; c.Sharpe != 0 {
		t.Errorf("flat Sharpe = %v", c.Sharpe)
	}
	if c := byName["no_negative_day"]; !c.SortinoInfinite {
		t.Errorf("no_negative_day Sortino must be infinite")
	}
	if c := byName["empty"]; c.AnnualReturn.Reason != AnnualReasonNoObservations || len(c.Rolling30) != 0 {
		t.Errorf("empty: %+v", c.AnnualReturn)
	}
}
