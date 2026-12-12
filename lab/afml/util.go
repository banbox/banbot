package afml

import "math"

func afmlFinite(x float64) bool { return !math.IsNaN(x) && !math.IsInf(x, 0) }

func finite(x float64) bool { return afmlFinite(x) }
