package ormtest

import (
	"math"
	"time"
)

const FinTestDay = int64(86400000)

func FinTestMS(y int, m time.Month, d int) int64 {
	return time.Date(y, m, d, 0, 0, 0, 0, time.UTC).UnixMilli()
}

func FinSameValue(a, b float64) bool { return a == b || (math.IsNaN(a) && math.IsNaN(b)) }
