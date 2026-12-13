package refdata

import (
	"context"
	"testing"

	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage"
)

// The VersionedTable contract, run against both backends through the membership fake: a write cycle plans from
// the current rows, tombstones are visible to the planner but not to readers, an unchanged plan writes nothing
// and a removed key can be saved again.
func TestVersionedTableContractOnBothBackends(t *testing.T) {
	ormtest.MemBothBackends(t, func(t *testing.T, quest bool) {
		q, db := newMemTestQueries(t, quest, 4)
		ctx := context.Background()
		one := Membership{Group: "index:a", Sid: 1, StartMS: 10, EndMS: 0, Weight: 0.5}

		n, err := membershipTable.Write(ctx, q, "index:a", func(stored map[membershipKey]membershipRow) []membershipRow {
			if len(stored) != 0 {
				t.Fatalf("empty table planned from %d rows", len(stored))
			}
			return []membershipRow{{Membership: one}}
		})
		if err != nil || n != 1 {
			t.Fatalf("first write = %d, %v", n, err)
		}

		// A plan that sees the stored row and changes nothing writes nothing.
		before := len(db.log)
		n, err = membershipTable.Write(ctx, q, "index:a", func(stored map[membershipKey]membershipRow) []membershipRow {
			if row, ok := stored[one.key()]; !ok || row.Weight != 0.5 || row.deleted {
				t.Fatalf("stored = %+v", stored)
			}
			return nil
		})
		if err != nil || n != 0 || len(db.log) != before {
			t.Fatalf("empty plan wrote: n=%d err=%v log=%v", n, err, db.log[before:])
		}

		// Remove: the planner then sees the key as deleted on QuestDB (a tombstone version) and not at all on
		// PG (the row is gone); readers see neither.
		if _, err = membershipTable.Write(ctx, q, "index:a", func(stored map[membershipKey]membershipRow) []membershipRow {
			row := stored[one.key()]
			row.deleted = true
			return []membershipRow{row}
		}); err != nil {
			t.Fatal(err)
		}
		live, rerr := membershipTable.Current(ctx, q, storage.CurrentFilter{Keys: []storage.CondFn{storage.Eq("grp", "index:a")}}, "")
		if rerr != nil || len(live) != 0 {
			t.Fatalf("removed row still readable: %v %v", live, rerr)
		}
		all, rerr := membershipTable.Current(ctx, q, storage.CurrentFilter{Keys: []storage.CondFn{storage.Eq("grp", "index:a")}, Tombstones: true}, "")
		if rerr != nil {
			t.Fatal(rerr)
		}
		if quest && (len(all) != 1 || !all[0].deleted) {
			t.Fatalf("quest keeps the tombstone: %+v", all)
		}
		if !quest && len(all) != 0 {
			t.Fatalf("pg deletes the row: %+v", all)
		}

		// Saving the removed key again revives it.
		if _, err = membershipTable.Write(ctx, q, "index:a", func(stored map[membershipKey]membershipRow) []membershipRow {
			return []membershipRow{{Membership: one}}
		}); err != nil {
			t.Fatal(err)
		}
		if live, rerr = membershipTable.Current(ctx, q, storage.CurrentFilter{Keys: []storage.CondFn{storage.Eq("grp", "index:a")}}, ""); rerr != nil || len(live) != 1 {
			t.Fatalf("revived row = %v %v", live, rerr)
		}
	})
}

// A cancelled context stops a write before it touches the table.
func TestVersionedTableWriteHonorsCancellation(t *testing.T) {
	ormtest.MemBothBackends(t, func(t *testing.T, quest bool) {
		q, db := newMemTestQueries(t, quest, 4)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, err := membershipTable.Write(ctx, q, "index:a", func(map[membershipKey]membershipRow) []membershipRow {
			t.Fatal("planned after cancellation")
			return nil
		}); err == nil {
			t.Fatal("cancelled write succeeded")
		}
		if len(db.log) != 0 {
			t.Fatalf("cancelled write touched the table: %v", db.log)
		}
	})
}
