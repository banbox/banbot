package ormtest

import (
	"context"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/qdbx"
)

type AdjFakeFactor struct {
	Ts      time.Time
	Row     orm.AdjFactor
	Deleted bool
}

func AdjFakeRowLiterals(sql string) []string {
	return strings.Split(sql[strings.Index(sql, "VALUES ")+len("VALUES "):], "),(")
}

var (
	AdjFakeLowerBound = regexp.MustCompile(`start_ms >= \$(\d+)`)
	AdjFakeUpperBound = regexp.MustCompile(`start_ms < \$(\d+)`)
)

const AdjTestNow = int64(1_760_000_000_000)

// scriptedPoll is a visibility poll that checks at most checks times and never sleeps.
func ScriptedPoll(checks int) qdbx.PollFunc {
	return func(_ context.Context, _ qdbx.Window, check func() (bool, error)) (bool, error) {
		for i := 0; i < checks; i++ {
			ok, err := check()
			if err != nil {
				return false, err
			}
			if ok {
				return true, nil
			}
		}
		return false, nil
	}
}

func AdjBothBackends(t *testing.T, run func(t *testing.T, quest bool)) {
	t.Helper()
	for _, quest := range []bool{true, false} {
		name := "timescaledb"
		if quest {
			name = "questdb"
		}
		t.Run(name, func(t *testing.T) { run(t, quest) })
	}
}
