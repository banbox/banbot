package series

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/jackc/pgx/v5"
)

func visibleTestInfo() *orm.SeriesInfo {
	return orm.NewSeriesInfo("macro", "1m", []orm.SeriesField{{Name: "value", Type: "float"}})
}

// planQuestSeriesVisibility is pure: one pending row is read by key, several by the window of their times.
func TestPlanQuestSeriesVisibility(t *testing.T) {
	binding := orm.NormalizedSeriesBinding(visibleTestInfo().Binding)
	one, err := planQuestSeriesVisibility(binding, 7, []*orm.DataRecord{{Sid: 7, TimeMS: 100, EndMS: 200, Values: map[string]any{"value": 1.5}}})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(one.sqlText, `WHERE "sid" = $1 AND "ts" = $2`) || len(one.args) != 2 || len(one.expected) != 1 {
		t.Fatalf("single plan = %q %v", one.sqlText, one.args)
	}
	many, err := planQuestSeriesVisibility(binding, 7, []*orm.DataRecord{
		{Sid: 7, TimeMS: 300, EndMS: 400, Values: map[string]any{"value": 1.0}},
		{Sid: 7, TimeMS: 100, EndMS: 200, Values: map[string]any{"value": 2.0}},
		{Sid: 7, TimeMS: 200, EndMS: 300, Values: map[string]any{"value": 3.0}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(many.sqlText, `"ts" >= $2 AND "ts" <= $3`) || len(many.args) != 3 || len(many.expected) != 3 {
		t.Fatalf("range plan = %q %v", many.sqlText, many.args)
	}
	if lo, hi := many.args[1].(time.Time).UnixMilli(), many.args[2].(time.Time).UnixMilli(); lo != 100 || hi != 300 {
		t.Fatalf("range bounds = [%d,%d], want the min and max time whatever the row order", lo, hi)
	}
	if _, err = planQuestSeriesVisibility(binding, 7, []*orm.DataRecord{{Sid: 7, TimeMS: 1, EndMS: 2, Values: map[string]any{"value": "x"}}}); err == nil || err.Code != core.ErrBadConfig {
		t.Fatalf("a value of the wrong type is not rejected before any read: %v", err)
	}
}

// When the rows never become readable the wait gives up with a read error after polling the table, and it
// executes nothing: the caller keeps its recovery marker.
func TestWaitForQuestSeriesVisibleTimesOutWithoutWriting(t *testing.T) {
	info := visibleTestInfo()
	pending := &orm.DataRecord{Sid: 7, TimeMS: 100, EndMS: 200, Values: map[string]any{"value": 1.25}}
	rowCalls := 0
	db := &ormtest.VisibilityDBStub{QueryRowX: func(sqlText string, _ ...interface{}) pgx.Row {
		if strings.Contains(sqlText, "wal_tables()") {
			return ormtest.ScriptedRow{Values: []any{int64(1), int64(1)}}
		}
		rowCalls++
		return ormtest.ScriptedRow{Err: pgx.ErrNoRows}
	}}
	err := waitForQuestSeriesVisible(context.Background(), storagetest.TestQueries(t, db, true, storagetest.CompactWaitScript(3)), info, 7, 100, pending)
	if err == nil || err.Code != core.ErrDbReadFail || !strings.Contains(err.Error(), "questdb series rows not visible in time") {
		t.Fatalf("a row that never shows up is not a timeout: %v", err)
	}
	if rowCalls != 3 {
		t.Fatalf("row polls = %d, want the 3 scripted checks", rowCalls)
	}
}

// A table whose WAL never catches up stops the wait before any row is read.
func TestWaitForQuestSeriesVisibleStopsWhenWalNotApplied(t *testing.T) {
	info := visibleTestInfo()
	pending := &orm.DataRecord{Sid: 7, TimeMS: 100, EndMS: 200, Values: map[string]any{"value": 1.25}}
	walCalls, rowCalls := 0, 0
	db := &ormtest.VisibilityDBStub{QueryRowX: func(sqlText string, _ ...interface{}) pgx.Row {
		if strings.Contains(sqlText, "wal_tables()") {
			walCalls++
			return ormtest.ScriptedRow{Values: []any{int64(5), int64(3)}} // sequencer ahead of the writer
		}
		rowCalls++
		return ormtest.ScriptedRow{Err: pgx.ErrNoRows}
	}}
	err := waitForQuestSeriesVisible(context.Background(), storagetest.TestQueries(t, db, true, storagetest.CompactWaitScript(2)), info, 7, 100, pending)
	if err == nil || !strings.Contains(err.Error(), "questdb series WAL not applied in time") {
		t.Fatalf("an unapplied WAL is not reported: %v", err)
	}
	if walCalls != 2 || rowCalls != 0 {
		t.Fatalf("wal polls = %d row reads = %d, want 2 and 0", walCalls, rowCalls)
	}
}
