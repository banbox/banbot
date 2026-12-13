package ormtest

import (
	"regexp"
	"testing"
)

var (
	MemFakeGroupArg = regexp.MustCompile(`grp = \$(\d+)`)
	MemFakeAtArg    = regexp.MustCompile(`start_ms <= \$(\d+)`)
	MemFakeSidList  = regexp.MustCompile(`sid IN \(([\d,]+)\)`)
	MemFakeGroupIn  = regexp.MustCompile(`grp IN \(([^)]+)\)`)
)

func MemBothBackends(t *testing.T, run func(t *testing.T, quest bool)) {
	t.Helper()
	t.Run("questdb", func(t *testing.T) { run(t, true) })
	t.Run("timescale", func(t *testing.T) { run(t, false) })
}
