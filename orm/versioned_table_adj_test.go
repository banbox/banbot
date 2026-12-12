package orm

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/banbox/banbot/core"
)

// WriteMany waits for the newest version of every scope it wrote, and on QuestDB reports the written count with
// the timeout so the caller knows the versions stay.
func TestVersionedTableWriteManyAwaitsEveryScope(t *testing.T) {
	adjBothBackends(t, func(t *testing.T, quest bool) {
		env := newAdjTestEnv(t, quest, 3)
		ctx, db, q := context.Background(), env.db, env.q
		rows := []adjFactorRow{
			{AdjFactor: AdjFactor{Sid: 1, StartMs: 10, Factor: 1.5}},
			{AdjFactor: AdjFactor{Sid: 2, StartMs: 10, Factor: 2.5}},
			{AdjFactor: AdjFactor{Sid: 1, StartMs: 20, Factor: 1.6}},
		}
		db.applyAfter = 0
		n, err := adjFactorTable.WriteMany(ctx, q, rows, AppendOpts{})
		if err != nil || n != 3 {
			t.Fatalf("write many = %d, %v", n, err)
		}
		if quest && db.factorProbes != 2 {
			t.Fatalf("visibility probes = %d, want one per scope", db.factorProbes)
		}
		if got := len(db.liveFactors()); got != 3 {
			t.Fatalf("visible rows = %d", got)
		}
		if !quest {
			return
		}
		db.applyAfter, db.factorProbes = -1, 0
		more := []adjFactorRow{{AdjFactor: AdjFactor{Sid: 3, StartMs: 10, Factor: 3}}, {AdjFactor: AdjFactor{Sid: 4, StartMs: 10, Factor: 4}}}
		n, err = adjFactorTable.WriteMany(ctx, q, more, AppendOpts{})
		requireAdjErr(t, err, core.ErrDbReadFail, "table=adj_factors_q sid=3")
		if n != 2 || len(db.pendingFactors) != 2 || db.factorProbes != 3 {
			t.Fatalf("timeout keeps the versions: n=%d pending=%d probes=%d", n, len(db.pendingFactors), db.factorProbes)
		}
	})
}

// Remove hard-deletes with one statement on PG and writes tombstone versions stamped after the floor on
// QuestDB, for the related-line filter and its bounds.
func TestVersionedTableRemoveRelatedLineWithBounds(t *testing.T) {
	adjBothBackends(t, func(t *testing.T, quest bool) {
		env := newAdjTestEnv(t, quest, 5)
		ctx, db, q := context.Background(), env.db, env.q
		if _, err := q.AddAdjFactors(ctx, []AddAdjFactorsParams{
			{Sid: 100, SubID: 11, StartMs: 10, Factor: 1},
			{Sid: 100, SubID: 12, StartMs: 50, Factor: 0.9},
			{Sid: 7, SubID: 0, StartMs: 10, Factor: 2},
			{Sid: 8, SubID: 11, StartMs: 10, Factor: 3}, // takes part in the line of contract 11
		}); err != nil {
			t.Fatal(err)
		}
		db.apply()
		floor := time.Now().UTC()
		n, err := adjFactorTable.Remove(ctx, q, CurrentFilter{Keys: adjFactorConds(11, true, 0, 40)}, floor)
		if err != nil {
			t.Fatal(err)
		}
		if quest != (n == 2) {
			t.Fatalf("removed %d rows, quest=%v", n, quest)
		}
		if quest {
			db.apply()
			for _, v := range db.factors {
				if v.deleted && v.ts.Before(floor) {
					t.Fatalf("tombstone %v is not stamped after the floor", v.ts)
				}
			}
		}
		left := db.liveFactors()
		if len(left) != 2 || left[0].Sid != 7 || left[1].Sid != 100 || left[1].SubID != 12 {
			t.Fatalf("remaining rows: %+v", left)
		}
	})
}

// A plan error aborts the cycle without writing, with the backend's error code; the insert-only write of PG
// refuses a duplicate key.
func TestVersionedTableWriteCycleErrorsAndInsertOnly(t *testing.T) {
	adjBothBackends(t, func(t *testing.T, quest bool) {
		env := newAdjTestEnv(t, quest, 5)
		ctx, db, q := context.Background(), env.db, env.q
		_, err := adjFactorTable.WriteCycle(ctx, q, int32(7), "sid=7", AppendOpts{InsertOnly: true}, false, " ORDER BY start_ms",
			func([]adjFactorRow) ([]adjFactorRow, error) { return nil, errTestPlan })
		want := core.ErrDbExecFail
		if quest {
			want = core.ErrDbReadFail
		}
		if err == nil || err.Code != want {
			t.Fatalf("plan error: %v, want code %d", err, want)
		}
		if len(db.factors)+len(db.pendingFactors) != 0 {
			t.Fatal("a failed plan wrote rows")
		}
		row := adjFactorRow{AdjFactor: AdjFactor{Sid: 7, StartMs: 10, Factor: 2, Share: 1}}
		plan := func([]adjFactorRow) ([]adjFactorRow, error) { return []adjFactorRow{row}, nil }
		if n, err := adjFactorTable.WriteCycle(ctx, q, int32(7), "sid=7", AppendOpts{InsertOnly: true}, false, " ORDER BY start_ms", plan); err != nil || n != 1 {
			t.Fatalf("first cycle = %d, %v", n, err)
		}
		db.apply()
		if !quest {
			if n, err := adjFactorTable.WriteCycle(ctx, q, int32(7), "sid=7", AppendOpts{InsertOnly: true}, false, " ORDER BY start_ms", plan); err == nil || n != 0 {
				t.Fatalf("duplicate insert = %d, %v", n, err)
			}
		}
	})
}

var errTestPlan = errors.New("plan failed")
