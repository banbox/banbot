package series

import (
	"context"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// The quiet gap is waited for: a coverage write that never becomes visible is a retryable timeout.
func TestCoverQuietGapVisibilityTimeout(t *testing.T) {
	const sid = int32(781)
	// the write is accepted and the persisted coverage never shows it
	db := &ormtest.VisibilityDBStub{
		QueryX: func(string, ...interface{}) (pgx.Rows, error) { return &ormtest.StaleCoveredRows{Idx: 0}, nil },
		ExecX: func(string, ...interface{}) (pgconn.CommandTag, error) {
			return pgconn.NewCommandTag("INSERT 0 1"), nil
		},
	}
	tq := storagetest.TestQueries(t, db, true, storagetest.QuestScriptedPoll(1))
	ins := &orm.Instrument{ID: sid}
	srangesCacheUpdateOn(tq, sid, ins.BarTable("1m"), "1m", []srangeSpan{{StartMs: 60_000, StopMs: 120_000, HasData: true}})
	q := On(tq.WithKlineRuntimeOptions(ormStorage.NewKlineRuntimeOptions(nil, nil, 1_000_000, tq.Store)))
	err := q.CoverQuietGap(context.Background(), ins, "1m", 120_000, 240_000)
	if err == nil || err.Code != core.ErrTimeout {
		t.Fatalf("expected a retryable coverage timeout, got %v", err)
	}
	// nothing to record: no gap, a gap over the bound, or no stored bar before it
	for _, gap := range [][2]int64{{120_000, 120_000}, {120_000, 120_000 + MaxQuietGapMSecs + 60_000}} {
		if err = q.CoverQuietGap(context.Background(), ins, "1m", gap[0], gap[1]); err != nil {
			t.Fatal(err)
		}
	}
}
