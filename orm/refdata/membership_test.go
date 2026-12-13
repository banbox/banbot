package refdata

import (
	"context"
	"math/rand"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg"
)

func memTestRows(group string) []*Membership {
	return []*Membership{
		{Group: group, Sid: 7, StartMS: 10 * ormtest.MemDay, Weight: 0.3},
		{Group: group, Sid: 8, StartMS: 10 * ormtest.MemDay, EndMS: 30 * ormtest.MemDay},
		{Group: group, Sid: 8, StartMS: 50 * ormtest.MemDay},
	}
}

func TestMembershipRoundTripIdempotentSaveCloseAndRemoval(t *testing.T) {
	ormtest.MemBothBackends(t, func(t *testing.T, quest bool) {
		q, db := newMemTestQueries(t, quest, 5)
		ctx := context.Background()
		table := membershipTablePg
		if quest {
			table = membershipTableQ
		}
		group := IndexGroup("000300.SH")
		rows := memTestRows(group)
		if n, err := On(q).saveMemberships(ctx, append(rows, &Membership{Group: FlagGroup("x"), Sid: 7, StartMS: 1})); err != nil || n != 4 {
			t.Fatalf("first save wrote %d rows, err=%v", n, err)
		}
		if got := memList(t, q, group); !reflect.DeepEqual(got, []Membership{*rows[0], *rows[1], *rows[2]}) {
			t.Fatalf("rows = %+v", got)
		}
		execs := db.Execs(table)
		if n, err := On(q).saveMemberships(ctx, rows); err != nil || n != 0 || db.Execs(table) != execs {
			t.Fatalf("repeated save wrote %d rows, err=%v", n, err)
		}
		// closing is saving the key with an end
		if err := On(q).SaveMemberships(ctx, []*Membership{{Group: group, Sid: 7, StartMS: 10 * ormtest.MemDay, EndMS: 60 * ormtest.MemDay, Weight: 0.3}}); err != nil {
			t.Fatal(err)
		}
		for at, want := range map[int64][]int32{
			10*ormtest.MemDay - 1: nil, 10 * ormtest.MemDay: {7, 8}, 30 * ormtest.MemDay: {7}, 50 * ormtest.MemDay: {7, 8}, 60 * ormtest.MemDay: {8},
		} {
			if got, err := On(q).MembersAt(ctx, group, at); err != nil || !slices.Equal(got, want) {
				t.Fatalf("MembersAt(%d) = %v err=%v, want %v", at, got, err, want)
			}
		}
		if err := On(q).DelMemberships(ctx, []*Membership{{Group: group, Sid: 8, StartMS: 50 * ormtest.MemDay}, {Group: group, Sid: 99, StartMS: 5}}); err != nil {
			t.Fatal(err)
		}
		if got := memList(t, q, group, 8); len(got) != 1 || got[0].EndMS != 30*ormtest.MemDay {
			t.Fatalf("after the removal = %+v", got)
		}
		if quest {
			last := db.rows[len(db.rows)-1]
			if !last.row.deleted || last.row.Sid != 8 {
				t.Fatalf("a removal on QuestDB must be a tombstone version, got %+v", last.row)
			}
		}
		if err := On(q).SaveMemberships(ctx, []*Membership{rows[2]}); err != nil {
			t.Fatal(err)
		}
		if got := memList(t, q, group, 8); len(got) != 2 {
			t.Fatalf("a removed key saved again must be live: %+v", got)
		}
		groups, err := On(q).ListMembershipGroups(ctx, "index:")
		if err != nil || !slices.Equal(groups, []string{group}) {
			t.Fatalf("groups = %v err=%v", groups, err)
		}
	})
}

func TestSaveMembershipsRejectsInvalidRowsBeforeWriting(t *testing.T) {
	q, db := newMemTestQueries(t, true, 3)
	for name, row := range map[string]*Membership{
		"no group":         {Sid: 1, StartMS: 1},
		"no sid":           {Group: "index:a", StartMS: 1},
		"end before start": {Group: "index:a", Sid: 1, StartMS: 10, EndMS: 10},
		"negative weight":  {Group: "index:a", Sid: 1, StartMS: 1, Weight: -0.1},
		"quote in group":   {Group: "index:a'b", Sid: 1, StartMS: 1},
		"nil":              nil,
	} {
		err := On(q).SaveMemberships(context.Background(), []*Membership{{Group: "index:a", Sid: 2, StartMS: 1}, row})
		if err == nil || err.Code != core.ErrBadConfig {
			t.Fatalf("%s: error = %v", name, err)
		}
	}
	if len(db.log) != 0 {
		t.Fatalf("an invalid batch reached the database: %v", db.log)
	}
}

func TestSaveMembershipsQuestPollsUntilTheVersionsAreVisible(t *testing.T) {
	q, db := newMemTestQueries(t, true, 5)
	db.applyAfter = 2 // the first two probes still miss the inserted versions
	if n, err := On(q).saveMemberships(context.Background(), memTestRows("index:a")); err != nil || n != 3 {
		t.Fatalf("save wrote %d rows, err=%v", n, err)
	}
	if db.rowProbes != 3 {
		t.Fatalf("visibility polls = %d, want 3", db.rowProbes)
	}
	for i := 1; i < len(db.rows); i++ {
		if !db.rows[i].ts.After(db.rows[i-1].ts) {
			t.Fatalf("version %d does not follow version %d", i, i-1)
		}
	}
}

func TestSaveMembershipsQuestVisibilityTimeoutKeepsRowsAndRetryWritesNothing(t *testing.T) {
	q, db := newMemTestQueries(t, true, 3)
	ctx := context.Background()
	db.applyAfter = -1 // the WAL never applies inside the wait
	n, err := On(q).saveMemberships(ctx, memTestRows("index:a"))
	ormtest.RequireAdjErr(t, err, core.ErrDbReadFail, "table=membership_q grp=index:a")
	if n != 3 || db.rowProbes != 3 {
		t.Fatalf("written=%d polls=%d, want 3 rows and the whole wait budget of 3", n, db.rowProbes)
	}
	if len(db.pendingRows) != 3 || db.Execs(membershipTableQ) != 1 {
		t.Fatalf("a timeout must keep the written versions and write nothing else: pending=%d log=%v", len(db.pendingRows), db.log)
	}
	for _, v := range db.pendingRows {
		if v.row.deleted {
			t.Fatalf("timeout rolled a version back with a tombstone: %+v", v.row)
		}
	}

	// While the WAL is still behind, the read is empty. A writer must not plan from it: neither a second
	// save nor a removal may reach the table.
	db.walLag[membershipTableQ] = -1
	_, err = On(q).saveMemberships(ctx, memTestRows("index:a"))
	ormtest.RequireAdjErr(t, err, core.ErrDbReadFail, "WAL not applied before timeout: table=membership_q grp=index:a")
	if err := On(q).DelMemberships(ctx, memTestRows("index:a")[:1]); err == nil {
		t.Fatal("a removal planned from an unapplied WAL")
	}
	if db.Execs(membershipTableQ) != 1 {
		t.Fatalf("a writer planned from an unapplied WAL: %v", db.log)
	}

	// The WAL applies later. The retry finds the rows and writes nothing.
	db.walLag[membershipTableQ] = 0
	db.apply()
	if n, err := On(q).saveMemberships(ctx, memTestRows("index:a")); err != nil || n != 0 || db.Execs(membershipTableQ) != 1 {
		t.Fatalf("retry wrote %d rows (log %v), err=%v", n, db.log, err)
	}
	if got := memList(t, q, "index:a"); len(got) != 3 {
		t.Fatalf("after retry = %+v", got)
	}
}

func TestSaveMembershipsQuestWaitsForAppliedWalAndRejectsSuspended(t *testing.T) {
	q, db := newMemTestQueries(t, true, 5)
	ctx := context.Background()
	db.walLag[membershipTableQ] = 2
	if err := On(q).SaveMemberships(ctx, memTestRows("index:a")); err != nil {
		t.Fatal(err)
	}
	if db.walProbes[membershipTableQ] < 3 {
		t.Fatalf("WAL polls before planning = %d, want at least 3", db.walProbes[membershipTableQ])
	}
	db.walSuspended[membershipTableQ] = true
	err := On(q).SaveMemberships(ctx, []*Membership{{Group: "index:a", Sid: 9, StartMS: 1}})
	ormtest.RequireAdjErr(t, err, core.ErrDbReadFail, "suspended")
	if db.Execs(membershipTableQ) != 1 {
		t.Fatalf("wrote to a suspended table: %v", db.log)
	}
}

func TestMembershipTablesAreRegisteredForBothBackends(t *testing.T) {
	for _, table := range []string{membershipTableQ, membershipSyncTableQ} {
		if compacted := storage.CompactMeta(table) != nil; compacted || !storage.IsVersionedTable(table) {
			t.Fatalf("%s must be a versioned table that is never compacted", table)
		}
	}
	step := SchemaStep()
	found := step.Name == "membership" && step.Quest != nil && step.Pg != nil
	if !found {
		t.Fatal("the membership schema step must exist for both backends")
	}
	if !strings.Contains((&storage.QuestBackend{}).DDL(membershipSpec)[0], "DEDUP UPSERT KEYS(grp, sid, start_ms, ts)") ||
		!strings.Contains((&storage.PgBackend{}).DDL(membershipSpec)[0], "PRIMARY KEY (grp, sid, start_ms)") {
		t.Fatal("membership key definition changed")
	}
}

func TestMembershipGroupNames(t *testing.T) {
	if IndexGroup("000300.SH") != "index:000300.SH" || SectorGroup("SW2021", "801010.SI") != "sector:SW2021:801010.SI" ||
		SectorPrefix("SW2021") != "sector:SW2021:" || GroupRiskWarning != "flag:risk_warning" || GroupSuspended != "flag:suspended" {
		t.Fatal("group names changed")
	}
}

func memSnapshot(timeMS int64, pairs ...float64) membershipSnapshot {
	snap := membershipSnapshot{timeMS: timeMS, weights: map[int32]float64{}}
	for i := 0; i < len(pairs); i += 2 {
		snap.weights[int32(pairs[i])] = pairs[i+1]
	}
	return snap
}

func memValues(rows []*Membership) []Membership {
	out := make([]Membership, len(rows))
	for i, row := range rows {
		out[i] = *row
	}
	return out
}

func TestMembershipFromSnapshots(t *testing.T) {
	const g = "index:a"
	a, b, c := 100*ormtest.MemDay, 130*ormtest.MemDay, 160*ormtest.MemDay
	// first sync: members start at the first snapshot (no history is invented before it), a member missing
	// from the next snapshot ends at that snapshot's time, a new weight splits the interval
	rows, last := membershipFromSnapshots(g, nil, []membershipSnapshot{
		memSnapshot(b, 1, 0.6, 3, 0.4), // out of order on purpose
		memSnapshot(a, 1, 0.5, 2, 0.5),
	}, 0)
	want := []Membership{
		{Group: g, Sid: 1, StartMS: a, EndMS: b, Weight: 0.5},
		{Group: g, Sid: 1, StartMS: b, Weight: 0.6},
		{Group: g, Sid: 2, StartMS: a, EndMS: b, Weight: 0.5},
		{Group: g, Sid: 3, StartMS: b, Weight: 0.4},
	}
	if last != b || !reflect.DeepEqual(memValues(rows), want) {
		t.Fatalf("last=%d rows=%+v", last, memValues(rows))
	}
	// incremental: the stored open intervals are the member list of the last snapshot
	stored := rows
	rows, last = membershipFromSnapshots(g, stored, []membershipSnapshot{
		memSnapshot(b, 1, 0.9),          // already applied: ignored
		memSnapshot(c - ormtest.MemDay), // empty: ignored, closes nothing
		memSnapshot(c, 1, 0.6, 4, 0.4),  // 3 left, 4 joined, 1 unchanged
	}, b)
	want = []Membership{
		{Group: g, Sid: 3, StartMS: b, EndMS: c, Weight: 0.4},
		{Group: g, Sid: 4, StartMS: c, Weight: 0.4},
	}
	if last != c || !reflect.DeepEqual(memValues(rows), want) {
		t.Fatalf("incremental: last=%d rows=%+v", last, memValues(rows))
	}
	// a source without weights never splits an interval
	rows, _ = membershipFromSnapshots(g, nil, []membershipSnapshot{memSnapshot(a, 1, 0, 2, 0), memSnapshot(b, 1, 0, 2, 0)}, 0)
	if len(rows) != 2 || rows[0].EndMS != 0 || rows[0].StartMS != a {
		t.Fatalf("weightless snapshots = %+v", memValues(rows))
	}
	// a stored interval that starts at or after a snapshot is not judged by it
	rows, _ = membershipFromSnapshots(g, []*Membership{{Group: g, Sid: 9, StartMS: c}}, []membershipSnapshot{memSnapshot(b, 1, 0)}, 0)
	if len(rows) != 1 || rows[0].Sid != 1 {
		t.Fatalf("a later interval was closed by an earlier snapshot: %+v", memValues(rows))
	}
	// no snapshot: nothing to write, the watermark stays
	if rows, last = membershipFromSnapshots(g, stored, nil, b); len(rows) != 0 || last != b {
		t.Fatalf("no snapshots: rows=%v last=%d", rows, last)
	}
}

func TestSyncMembershipIsIncrementalOnBothBackends(t *testing.T) {
	ormtest.MemBothBackends(t, func(t *testing.T, quest bool) {
		q, db := newMemTestQueries(t, quest, 5)
		ctx := context.Background()
		src, resolve := ormtest.MemSyncSource()
		res, err := syncMembership(ctx, q, src, "fake", resolve, "index:a", 140*ormtest.MemDay)
		if err != nil || !res.Snapshot || res.Fetched != 4 || res.Written != 3 || res.SinceMS != 0 {
			t.Fatalf("first sync = %+v err=%v", res, err)
		}
		src.Snaps = append(src.Snaps, ormtest.MemSnap(160*ormtest.MemDay, "A", 0.5, "D", 0.5, "??", 0.1))
		res, err = syncMembership(ctx, q, src, "fake", resolve, "index:a", 170*ormtest.MemDay)
		if err != nil || res.Fetched != 3 || res.Written != 2 || !slices.Equal(res.Unknown, []string{"??"}) {
			t.Fatalf("second sync = %+v err=%v", res, err)
		}
		if want := [][2]int64{{0, 140 * ormtest.MemDay}, {130*ormtest.MemDay + 1, 170 * ormtest.MemDay}}; !reflect.DeepEqual(src.Calls, want) {
			t.Fatalf("source was asked for %v, want %v", src.Calls, want)
		}
		if got, _ := On(q).MembersAt(ctx, "index:a", 165*ormtest.MemDay); !slices.Equal(got, []int32{1, 4}) {
			t.Fatalf("members = %v", got)
		}
		state, err := On(q).GetMembershipSync(ctx, "index:a", "fake")
		if err != nil || state.ThroughMS != 170*ormtest.MemDay || state.SnapshotMS != 160*ormtest.MemDay {
			t.Fatalf("watermark = %+v err=%v", state, err)
		}
		// another source of the same group has its own watermark
		if other, err := On(q).GetMembershipSync(ctx, "index:a", "other"); err != nil || other != nil {
			t.Fatalf("watermark of another source = %+v err=%v", other, err)
		}
		// a sync that is not after the watermark does not ask the source
		calls := len(src.Calls)
		if _, err := syncMembership(ctx, q, src, "fake", resolve, "index:a", 150*ormtest.MemDay); err != nil || len(src.Calls) != calls {
			t.Fatalf("a sync before the watermark asked the source: err=%v calls=%v", err, src.Calls)
		}
		_ = db
	})
}

func TestSyncMembershipStoresIntervalsAndAsksFromTheWatermark(t *testing.T) {
	q, _ := newMemTestQueries(t, false, 3)
	ctx := context.Background()
	src := &ormtest.MemFakeSource{Intervals: []*banexg.GroupMember{
		{Symbol: "A", Start: 0, End: 0},
		{Symbol: "B", Start: 10 * ormtest.MemDay, End: 20 * ormtest.MemDay},
		{Symbol: "B", Start: 40 * ormtest.MemDay},
		{Symbol: "X", Start: 5 * ormtest.MemDay},
		{Symbol: "C", Start: 30 * ormtest.MemDay, End: 30 * ormtest.MemDay}, // not an interval: skipped
	}}
	_, resolve := ormtest.MemSyncSource()
	res, err := syncMembership(ctx, q, src, "fake", resolve, "sector:s:1", 50*ormtest.MemDay)
	if err != nil || res.Snapshot || res.Fetched != 5 || res.Written != 3 || !slices.Equal(res.Unknown, []string{"X"}) {
		t.Fatalf("first sync = %+v err=%v", res, err)
	}
	// the source closes an interval that was open at the watermark
	src.Intervals[2] = &banexg.GroupMember{Symbol: "B", Start: 40 * ormtest.MemDay, End: 55 * ormtest.MemDay}
	res, err = syncMembership(ctx, q, src, "fake", resolve, "sector:s:1", 60*ormtest.MemDay)
	if err != nil || res.SinceMS != 50*ormtest.MemDay-membershipIntervalLookbackMS || res.Written != 1 {
		t.Fatalf("second sync = %+v err=%v", res, err)
	}
	want := []Membership{
		{Group: "sector:s:1", Sid: 1},
		{Group: "sector:s:1", Sid: 2, StartMS: 10 * ormtest.MemDay, EndMS: 20 * ormtest.MemDay},
		{Group: "sector:s:1", Sid: 2, StartMS: 40 * ormtest.MemDay, EndMS: 55 * ormtest.MemDay},
	}
	if got := memList(t, q, "sector:s:1"); !reflect.DeepEqual(got, want) {
		t.Fatalf("rows = %+v", got)
	}
}

func TestSyncMembershipQuestTimeoutKeepsRowsAndTheOldWatermark(t *testing.T) {
	q, db := newMemTestQueries(t, true, 3)
	ctx := context.Background()
	src, resolve := ormtest.MemSyncSource()

	// 1. the membership versions do not become visible: the rows stay, no watermark is written
	db.applyAfter = -1
	res, err := syncMembership(ctx, q, src, "fake", resolve, "index:a", 140*ormtest.MemDay)
	ormtest.RequireAdjErr(t, err, core.ErrDbReadFail, "table=membership_q grp=index:a")
	if res == nil || res.Written != 3 || len(db.pendingRows) != 3 || db.Execs(membershipSyncTableQ) != 0 {
		t.Fatalf("res=%+v pending=%d log=%v", res, len(db.pendingRows), db.log)
	}
	// 2. the WAL applies; the retry asks for the same range, finds the rows, writes only the watermark
	db.apply()
	db.applyAfter = 0
	res, err = syncMembership(ctx, q, src, "fake", resolve, "index:a", 140*ormtest.MemDay)
	if err != nil || res.Written != 0 || db.Execs(membershipTableQ) != 1 || db.Execs(membershipSyncTableQ) != 1 {
		t.Fatalf("retry: res=%+v err=%v log=%v", res, err, db.log)
	}
	if !reflect.DeepEqual(src.Calls, [][2]int64{{0, 140 * ormtest.MemDay}, {0, 140 * ormtest.MemDay}}) {
		t.Fatalf("the retry must ask for the same range: %v", src.Calls)
	}

	// 3. the watermark version does not become visible: it stays written, the sync reports the timeout
	src.Snaps = append(src.Snaps, ormtest.MemSnap(160*ormtest.MemDay, "A", 0.5, "D", 0.5))
	db.holdMarks = true
	origMarks := len(db.marks)
	res, err = syncMembership(ctx, q, src, "fake", resolve, "index:a", 170*ormtest.MemDay)
	ormtest.RequireAdjErr(t, err, core.ErrDbReadFail, "table=membership_sync_q grp=index:a")
	if res == nil || res.Written != 2 || len(db.pendingMarks) != 1 || len(db.marks) != origMarks || db.pendingMarks[0].deleted {
		t.Fatalf("the watermark version must stay written and pending: pending=%+v", db.pendingMarks)
	}
	// 4. until the watermark table's WAL is applied, the next sync refuses to plan from the old watermark
	db.holdMarks = false
	db.walLag[membershipSyncTableQ] = -1
	calls := len(src.Calls)
	_, err2 := syncMembership(ctx, q, src, "fake", resolve, "index:a", 171*ormtest.MemDay)
	ormtest.RequireAdjErr(t, err2, core.ErrDbReadFail, "WAL not applied before timeout: table=membership_sync_q")
	if len(src.Calls) != calls {
		t.Fatal("a sync planned from a watermark that was not applied")
	}
	// 5. once applied the next sync continues after the newest snapshot
	db.walLag[membershipSyncTableQ] = 0
	db.apply()
	res, err2 = syncMembership(ctx, q, src, "fake", resolve, "index:a", 171*ormtest.MemDay)
	if err2 != nil || res.SinceMS != 160*ormtest.MemDay+1 || res.Written != 0 {
		t.Fatalf("after the watermark applied: res=%+v err=%v", res, err2)
	}
	if got, _ := On(q).MembersAt(ctx, "index:a", 165*ormtest.MemDay); !slices.Equal(got, []int32{1, 4}) {
		t.Fatalf("members = %v", got)
	}
}

func TestMembershipIndexLookups(t *testing.T) {
	sw := SectorPrefix("SW")
	idx := NewMembershipIndex([]*Membership{
		{Group: "index:a", Sid: 1, StartMS: 100, EndMS: 200, Weight: 0.1},
		{Group: "index:a", Sid: 1, StartMS: 200, EndMS: 300, Weight: 0.2}, // touching: the weight changed
		{Group: "index:a", Sid: 1, StartMS: 500, Weight: 0.3},
		{Group: "index:a", Sid: 2, StartMS: 0, EndMS: 1000},
		{Group: "index:a", Sid: 2, StartMS: 100, EndMS: 150}, // inside the longer one
		{Group: sw + "10", Sid: 1, StartMS: 0, EndMS: 400},
		{Group: sw + "20", Sid: 1, StartMS: 400},
		{Group: sw + "20", Sid: 3, StartMS: 50},
		{Group: sw + "30", Sid: 3, StartMS: 60}, // two sectors at once: the later start wins
		{Group: "sector:SWX:99", Sid: 1, StartMS: 0},
		nil, {Group: "", Sid: 1}, // skipped
	})
	if !slices.Equal(idx.Groups(), []string{"index:a", sw + "10", sw + "20", sw + "30", "sector:SWX:99"}) || idx.Len() != 10 {
		t.Fatalf("groups = %v len=%d", idx.Groups(), idx.Len())
	}
	for _, c := range []struct {
		sid  int32
		at   int64
		want bool
	}{
		{1, 99, false}, {1, 100, true}, {1, 199, true}, {1, 200, true}, {1, 299, true}, {1, 300, false}, {1, 499, false},
		{1, 500, true}, {1, 1 << 60, true}, {2, 0, true}, {2, 160, true}, {2, 999, true}, {2, 1000, false}, {3, 100, false},
	} {
		if got := idx.Contains("index:a", c.sid, c.at); got != c.want {
			t.Fatalf("Contains(index:a, %d, %d) = %v", c.sid, c.at, got)
		}
	}
	if idx.Contains("index:none", 1, 100) || (*MembershipIndex)(nil).Contains("index:a", 1, 100) {
		t.Fatal("an unknown group or a nil index has no members")
	}
	for at, want := range map[int64]float64{150: 0.1, 200: 0.2, 600: 0.3} {
		if w, ok := idx.Weight("index:a", 1, at); !ok || w != want {
			t.Fatalf("Weight at %d = %v %v", at, w, ok)
		}
	}
	if _, ok := idx.Weight("index:a", 1, 400); ok {
		t.Fatal("no weight outside an interval")
	}
	if w, ok := idx.Weight("index:a", 2, 160); !ok || w != 0 {
		t.Fatalf("weight inside the outer interval = %v %v", w, ok)
	}
	if got := idx.MembersAt("index:a", 250); !slices.Equal(got, []int32{1, 2}) {
		t.Fatalf("MembersAt = %v", got)
	}
	if got := idx.MembersAt("index:a", 400); !slices.Equal(got, []int32{2}) {
		t.Fatalf("MembersAt = %v", got)
	}
	if got := idx.GroupsOf("sector:", 1, 100); !slices.Equal(got, []string{sw + "10", "sector:SWX:99"}) {
		t.Fatalf("GroupsOf = %v", got)
	}
	if got := idx.GroupsOf(sw, 3, 100); !slices.Equal(got, []string{sw + "20", sw + "30"}) {
		t.Fatalf("GroupsOf = %v", got)
	}
	for _, c := range []struct {
		sid  int32
		at   int64
		code string
	}{{1, 100, "10"}, {1, 399, "10"}, {1, 400, "20"}, {3, 55, "20"}, {3, 100, "30"}, {3, 10, ""}, {7, 100, ""}} {
		code, ok := idx.GroupCode(sw, c.sid, c.at)
		if code != c.code || ok != (c.code != "") {
			t.Fatalf("GroupCode(%d, %d) = %q %v", c.sid, c.at, code, ok)
		}
	}
}

func TestMembershipIndexMatchesBruteForceOnRandomIntervals(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	groups := []string{"index:a", "index:b", "sector:s:1", "sector:s:2", "sector:t:1"}
	var rows []*Membership
	seen := map[string]bool{}
	for len(rows) < 2000 {
		row := &Membership{Group: groups[rng.Intn(len(groups))], Sid: int32(1 + rng.Intn(60)), StartMS: int64(rng.Intn(1000))}
		key := row.Group + string(rune(row.Sid)) + string(rune(row.StartMS))
		if seen[key] {
			continue
		}
		seen[key] = true
		if rng.Intn(5) > 0 {
			row.EndMS = row.StartMS + int64(1+rng.Intn(200))
		}
		rows = append(rows, row)
	}
	idx := NewMembershipIndex(rows)
	for i := 0; i < 20000; i++ {
		group, sid, at := groups[rng.Intn(len(groups))], int32(1+rng.Intn(62)), int64(rng.Intn(1300))-5
		want := false
		for _, row := range rows {
			if row.Group == group && row.Sid == sid && row.Covers(at) {
				want = true
				break
			}
		}
		if got := idx.Contains(group, sid, at); got != want {
			t.Fatalf("Contains(%s, %d, %d) = %v, want %v", group, sid, at, got, want)
		}
	}
	for i := 0; i < 200; i++ {
		group, at := groups[rng.Intn(len(groups))], int64(rng.Intn(1300))
		var want []int32
		for sid := int32(1); sid <= 60; sid++ {
			if idx.Contains(group, sid, at) {
				want = append(want, sid)
			}
		}
		if got := idx.MembersAt(group, at); !slices.Equal(got, want) {
			t.Fatalf("MembersAt(%s, %d) = %v, want %v", group, at, got, want)
		}
		sid := int32(1 + rng.Intn(60))
		var in []string
		for _, name := range groups {
			if strings.HasPrefix(name, "sector:s:") && idx.Contains(name, sid, at) {
				in = append(in, name)
			}
		}
		if got := idx.GroupsOf("sector:s:", sid, at); !slices.Equal(got, in) {
			t.Fatalf("GroupsOf(%d, %d) = %v, want %v", sid, at, got, in)
		}
		if _, ok := idx.GroupCode("sector:s:", sid, at); ok != (len(in) > 0) {
			t.Fatalf("GroupCode(%d, %d) ok=%v, groups %v", sid, at, ok, in)
		}
	}
}

func memBenchIndex() (*MembershipIndex, []string) {
	rng := rand.New(rand.NewSource(1))
	var rows []*Membership
	var groups []string
	for g := 0; g < 130; g++ {
		groups = append(groups, SectorGroup("SW2021", string(rune('A'+g%26))+string(rune('a'+g/26))))
	}
	for sid := int32(1); sid <= 5000; sid++ {
		start := int64(0)
		for k := 0; k < 3; k++ {
			end := start + int64(1+rng.Intn(1000))*ormtest.MemDay
			rows = append(rows, &Membership{Group: groups[rng.Intn(len(groups))], Sid: sid, StartMS: start, EndMS: end})
			start = end
		}
		if sid%17 == 0 {
			rows = append(rows, &Membership{Group: "index:000300.SH", Sid: sid, StartMS: int64(rng.Intn(500)) * ormtest.MemDay, Weight: 0.003})
		}
	}
	return NewMembershipIndex(rows), groups
}

func TestMembershipIndexLookupsDoNotAllocate(t *testing.T) {
	idx, _ := memBenchIndex()
	prefix := SectorPrefix("SW2021")
	sink := 0
	allocs := testing.AllocsPerRun(200, func() {
		if idx.Contains("index:000300.SH", 34, 600*ormtest.MemDay) {
			sink++
		}
		if _, ok := idx.GroupCode(prefix, 1234, 700*ormtest.MemDay); ok {
			sink++
		}
		if _, ok := idx.Weight("index:000300.SH", 34, 600*ormtest.MemDay); ok {
			sink++
		}
	})
	if allocs != 0 || sink == 0 {
		t.Fatalf("lookups allocate %v times per run (hits %d)", allocs, sink)
	}
}

func BenchmarkMembershipIndexContains(b *testing.B) {
	idx, groups := memBenchIndex()
	b.ReportAllocs()
	b.ResetTimer()
	hits := 0
	for i := 0; i < b.N; i++ {
		if idx.Contains(groups[i%len(groups)], int32(1+i%5000), int64(i%3000)*ormtest.MemDay) {
			hits++
		}
	}
	_ = hits
}

func BenchmarkMembershipIndexGroupCode(b *testing.B) {
	idx, _ := memBenchIndex()
	prefix := SectorPrefix("SW2021")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		idx.GroupCode(prefix, int32(1+i%5000), int64(i%3000)*ormtest.MemDay)
	}
}
