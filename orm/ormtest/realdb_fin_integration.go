package ormtest

import (
	"time"
)

type FinFakeCall struct {
	Statement, Period string
	Since             int64
}

func FinQuarterEnd(year int, q int) int64 {
	return time.Date(year, time.Month(q*3+1), 0, 0, 0, 0, 0, time.UTC).UnixMilli()
}

func ContainsSid(sids []int32, sid int32) bool {
	for _, s := range sids {
		if s == sid {
			return true
		}
	}
	return false
}

const (
	FinBenchSids    = 3000
	FinBenchSidBase = int32(1_100_000_000)
	FinBenchYears   = 10
)
