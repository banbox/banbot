package data

import (
	"testing"

	tools "github.com/banbox/banbot/cli/tool/offline"
)

func TestFilePerfPeriods(t *testing.T) {
	const yearsA, yearsCrypto = 1.0, 1.0
	for _, tc := range []struct {
		name  string
		n     int
		years float64
		want  int
	}{
		{"a-share daily returns (about 243 a year)", 243, yearsA, 243},
		{"24x7 daily returns", 365, yearsCrypto, 365},
		{"half a year of 24x7 daily returns", 183, 0.5, 366},
		{"hourly 24x7 returns", 8766, 1, 8766},
		{"unknown span is not annualised", 100, 0, 1},
		{"no observations", 0, 1, 1},
	} {
		if got := tools.FilePerfPeriods(tc.n, tc.years); got != tc.want {
			t.Errorf("%s: filePerfPeriods(%d, %v) = %d, want %d", tc.name, tc.n, tc.years, got, tc.want)
		}
	}
}
