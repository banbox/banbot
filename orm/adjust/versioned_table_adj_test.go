package adjust

import (
	"context"
	"testing"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/storage"
)

// WriteMany waits for the newest version of every scope it wrote, and on QuestDB reports the written count with
// the timeout so the caller knows the versions stay.
func TestVersionedTableWriteManyAwaitsEveryScope(t *testing.T) {
	orm.AdjBothBackends(t, func(t *testing.T, quest bool) {
		env := NewAdjTestEnv(t, quest, 3)
		ctx, db, q := context.Background(), env.Db, env.Q
		rows := []adjFactorRow{
			{AdjFactor: orm.AdjFactor{Sid: 1, StartMs: 10, Factor: 1.5}},
			{AdjFactor: orm.AdjFactor{Sid: 2, StartMs: 10, Factor: 2.5}},
			{AdjFactor: orm.AdjFactor{Sid: 1, StartMs: 20, Factor: 1.6}},
		}
		db.applyAfter = 0
		n, err := adjFactorTable.WriteMany(ctx, q, rows, storage.AppendOpts{})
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
		more := []adjFactorRow{{AdjFactor: orm.AdjFactor{Sid: 3, StartMs: 10, Factor: 3}}, {AdjFactor: orm.AdjFactor{Sid: 4, StartMs: 10, Factor: 4}}}
		n, err = adjFactorTable.WriteMany(ctx, q, more, storage.AppendOpts{})
		orm.RequireAdjErr(t, err, core.ErrDbReadFail, "table=adj_factors_q sid=3")
		if n != 2 || len(db.PendingFactors) != 2 || db.factorProbes != 3 {
			t.Fatalf("timeout keeps the versions: n=%d pending=%d probes=%d", n, len(db.PendingFactors), db.factorProbes)
		}
	})
}

// Purge hard-deletes with one statement on PG and writes tombstone versions stamped after the floor on
// QuestDB, for the related-line filter and its bounds.
func TestVersionedTablePurgeRelatedLineWithBounds(t *testing.T) {
	orm.AdjBothBackends(t, func(t *testing.T, quest bool) {
		env := NewAdjTestEnv(t, quest, 5)
		ctx, db, q := context.Background(), env.Db, env.Q
		if _, err := On(q).AddAdjFactors(ctx, []AddAdjFactorsParams{
			{Sid: 100, SubID: 11, StartMs: 10, Factor: 1},
			{Sid: 100, SubID: 12, StartMs: 50, Factor: 0.9},
			{Sid: 7, SubID: 0, StartMs: 10, Factor: 2},
			{Sid: 8, SubID: 11, StartMs: 10, Factor: 3}, // takes part in the line of contract 11
		}); err != nil {
			t.Fatal(err)
		}
		db.apply()
		floor := time.Now().UTC()
		n, err := adjFactorTable.Purge(ctx, q, storage.CurrentFilter{Keys: adjFactorConds(11, true, 0, 40)}, floor)
		if err != nil {
			t.Fatal(err)
		}
		if quest != (n == 2) {
			t.Fatalf("removed %d rows, quest=%v", n, quest)
		}
		if quest {
			db.apply()
			for _, v := range db.Factors {
				if v.Deleted && v.Ts.Before(floor) {
					t.Fatalf("tombstone %v is not stamped after the floor", v.Ts)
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
	orm.AdjBothBackends(t, func(t *testing.T, quest bool) {
		env := NewAdjTestEnv(t, quest, 5)
		ctx, db, q := context.Background(), env.Db, env.Q
		_, err := adjFactorTable.WriteCycle(ctx, q, int32(7), "sid=7", storage.AppendOpts{InsertOnly: true}, false, " ORDER BY start_ms",
			func([]adjFactorRow) ([]adjFactorRow, error) { return nil, orm.ErrTestPlan })
		want := core.ErrDbExecFail
		if quest {
			want = core.ErrDbReadFail
		}
		if err == nil || err.Code != want {
			t.Fatalf("plan error: %v, want code %d", err, want)
		}
		if len(db.Factors)+len(db.PendingFactors) != 0 {
			t.Fatal("a failed plan wrote rows")
		}
		row := adjFactorRow{AdjFactor: orm.AdjFactor{Sid: 7, StartMs: 10, Factor: 2, Share: 1}}
		plan := func([]adjFactorRow) ([]adjFactorRow, error) { return []adjFactorRow{row}, nil }
		if n, err := adjFactorTable.WriteCycle(ctx, q, int32(7), "sid=7", storage.AppendOpts{InsertOnly: true}, false, " ORDER BY start_ms", plan); err != nil || n != 1 {
			t.Fatalf("first cycle = %d, %v", n, err)
		}
		db.apply()
		if !quest {
			if n, err := adjFactorTable.WriteCycle(ctx, q, int32(7), "sid=7", storage.AppendOpts{InsertOnly: true}, false, " ORDER BY start_ms", plan); err == nil || n != 0 {
				t.Fatalf("duplicate insert = %d, %v", n, err)
			}
		}
	})
}
