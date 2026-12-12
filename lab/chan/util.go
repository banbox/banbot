package chanlab

import "math"

func afmlFinite(x float64) bool { return !math.IsNaN(x) && !math.IsInf(x, 0) }

func finite(x float64) bool { return afmlFinite(x) }

func pairPSD(p [2][2]float64) bool {
	for i := range 2 {
		for j := range 2 {
			if !finite(p[i][j]) {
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
