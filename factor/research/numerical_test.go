package research

import (
	"math"
	"strconv"
	"testing"

	fcore "github.com/banbox/banbot/factor/core"
)

func TestCorrelationNumericalScales(t *testing.T) {
	for _, scale := range []float64{1, 1e100, 1e200, 1e-200, math.SmallestNonzeroFloat64} {
		t.Run("scale="+strconv.FormatFloat(scale, 'g', -1, 64), func(t *testing.T) {
			points := []pair{{x: scale, y: 3 * scale}, {x: 2 * scale, y: 2 * scale}, {x: 3 * scale, y: scale}}
			for _, rank := range []bool{false, true} {
				got := correlation(points, rank)
				if got.Validity != fcore.Valid || !finiteValues(got.Value) || math.Abs(got.Value+1) > 1e-14 {
					t.Fatalf("rank=%v correlation=%+v, want -1", rank, got)
				}
			}
		})
	}
	for _, points := range [][]pair{
		{{x: -math.MaxFloat64, y: -math.MaxFloat64}, {x: math.MaxFloat64, y: math.MaxFloat64}},
		{{x: 1e308, y: 1}, {x: math.Nextafter(1e308, math.Inf(1)), y: 2}, {x: math.Nextafter(math.Nextafter(1e308, math.Inf(1)), math.Inf(1)), y: 3}},
	} {
		got := correlation(points, false)
		if got.Validity != fcore.Valid || !finiteValues(got.Value) || math.Abs(got.Value-1) > 1e-14 {
			t.Fatalf("extreme correlation=%+v, want 1", got)
		}
	}
}

func TestCorrelationOrdinaryAndTranslation(t *testing.T) {
	for _, shift := range []float64{0, 1e12} {
		got := correlation([]pair{{x: 1 + shift, y: 1}, {x: 2 + shift, y: 3}, {x: 3 + shift, y: 2}}, false)
		if got.Validity != fcore.Valid || math.Abs(got.Value-.5) > 1e-14 || !finiteValues(got.Value) || math.Abs(got.Value) > 1 {
			t.Fatalf("translated correlation=%+v, want .5", got)
		}
	}
	for _, points := range [][]pair{nil, {{x: 1, y: 2}}, {{x: 1, y: 1}, {x: 1, y: 2}}, {{x: math.NaN(), y: 1}, {x: 2, y: 2}}} {
		for _, rank := range []bool{false, true} {
			if got := correlation(points, rank); got.Validity == fcore.Valid {
				t.Fatalf("undefined correlation marked valid: %+v", got)
			}
		}
	}
}
