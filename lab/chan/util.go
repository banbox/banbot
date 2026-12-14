package chanlab

import (
	"math"

	"github.com/banbox/banbot/pkg/stats"
)

func pairPSD(p [2][2]float64) bool {
	for i := range 2 {
		for j := range 2 {
			if !stats.IsFinite(p[i][j]) {
				return false
			}
		}
	}
	if p[0][0] < 0 || p[1][1] < 0 || math.Abs(p[0][1]-p[1][0]) > 1e-12*math.Max(1, math.Max(math.Abs(p[0][1]), math.Abs(p[1][0]))) {
		return false
	}
	if p[0][0] == 0 || p[1][1] == 0 {
		return p[0][1] == 0 && p[1][0] == 0
	}
	return math.Abs(p[0][1]/math.Sqrt(p[0][0])/math.Sqrt(p[1][1])) <= 1+1e-12
}
