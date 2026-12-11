package orm

import (
	"context"
	"math/rand"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// Group membership on real servers: the versioned table, the as-of read in SQL against the in-memory index, and
// an incremental sync with a fake source. Groups are unique to the run.

func TestRealDBQuestMembership(t *testing.T) {
	storage, _ := realDBOpen(t, realDBQuestEnv, "questdb")
	realDBMembership(t, storage)
}

func TestRealDBTimescaleMembership(t *testing.T) {
	storage, _ := realDBOpen(t, realDBPgEnv, "timescale")
	realDBMembership(t, storage)
}

func memList(t *testing.T, q *Queries, group string, sids ...int32) []Membership {
	t.Helper()
	items, err := q.ListMemberships(context.Background(), group, sids)
	if err != nil {
		t.Fatal(err)
	}
	out := make([]Membership, 0, len(items))
	for _, item := range items {
		out = append(out, *item)
	}
	return out
}

func realDBMembership(t *testing.T, storage *Storage) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	q, conn, connErr := storage.Conn(ctx)
	if connErr != nil {
		t.Fatal(connErr)
	}
	defer conn.Release()
	quest := storage.IsQuestDB()

	table, syncTable := membershipTablePg, membershipSyncTablePg
	if quest {
		table, syncTable = membershipTableQ, membershipSyncTableQ
	}
	cols := realDBTableColumns(t, ctx, q, table)
	for _, name := range []string{"grp", "sid", "start_ms", "end_ms", "weight"} {
		if !cols[name] {
			t.Fatalf("%s lacks column %s: %v", table, name, cols)
		}
	}
	if cols := realDBTableColumns(t, ctx, q, syncTable); !cols["through_ms"] || !cols["snapshot_ms"] || !cols["source"] {
		t.Fatalf("%s columns = %v", syncTable, cols)
	}

	run := realDBRunID()
	index, sector, other := IndexGroup("RDB"+run+".SH"), SectorGroup("T"+run, "801010.SI"), SectorGroup("T"+run, "801020.SI")
	day := int64(86_400_000)

	// 1. round trip, idempotent save, group listing
	rows := []*Membership{
		{Group: index, Sid: 11, StartMS: 10 * day, Weight: 0.04},
		{Group: index, Sid: 12, StartMS: 10 * day, EndMS: 40 * day, Weight: 0.02},
		{Group: index, Sid: 12, StartMS: 60 * day, Weight: 0.01}, // left and came back
		{Group: sector, Sid: 11, StartMS: 0},                     // member since before the source's history
		{Group: other, Sid: 12, StartMS: 5 * day},
	}
	if n, err := q.saveMemberships(ctx, rows); err != nil || n != 5 {
		t.Fatalf("first save wrote %d rows, err=%v", n, err)
	}
	if n, err := q.saveMemberships(ctx, rows); err != nil || n != 0 {
		t.Fatalf("repeated save wrote %d rows, err=%v", n, err)
	}
	if got := memList(t, q, index); !reflect.DeepEqual(got, []Membership{*rows[0], *rows[1], *rows[2]}) {
		t.Fatalf("index rows = %+v", got)
	}
	if got := memList(t, q, index, 12); len(got) != 2 || got[0].Sid != 12 || got[1].StartMS != 60*day {
		t.Fatalf("rows of sid 12 = %+v", got)
	}
	groups, err := q.ListMembershipGroups(ctx, SectorPrefix("T"+run))
	if err != nil || !reflect.DeepEqual(groups, []string{sector, other}) {
		t.Fatalf("sector groups = %v err=%v", groups, err)
	}

	// 2. closing an interval is saving its key with an end; as-of reads in SQL
	if err := q.SaveMemberships(ctx, []*Membership{{Group: index, Sid: 11, StartMS: 10 * day, EndMS: 70 * day, Weight: 0.04}}); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		at   int64
		want []int32
	}{
		{10*day - 1, nil}, {10 * day, []int32{11, 12}}, {40*day - 1, []int32{11, 12}}, {40 * day, []int32{11}},
		{60 * day, []int32{11, 12}}, {70*day - 1, []int32{11, 12}}, {70 * day, []int32{12}},
	} {
		got, err := q.MembersAt(ctx, index, c.at)
		if err != nil || !slices.Equal(got, c.want) {
			t.Fatalf("MembersAt(%d) = %v err=%v, want %v", c.at, got, err, c.want)
		}
	}

	// 3. removal, and saving a removed key again
	if err := q.DelMemberships(ctx, []*Membership{{Group: index, Sid: 12, StartMS: 60 * day}, {Group: index, Sid: 99, StartMS: 1}}); err != nil {
		t.Fatal(err)
	}
	if got, _ := q.MembersAt(ctx, index, 65*day); !slices.Equal(got, []int32{11}) {
		t.Fatalf("after the removal = %v", got)
	}
	if err := q.SaveMemberships(ctx, []*Membership{rows[2]}); err != nil {
		t.Fatal(err)
	}
	if got, _ := q.MembersAt(ctx, index, 65*day); !slices.Equal(got, []int32{11, 12}) {
		t.Fatalf("after saving the removed key again = %v", got)
	}

	// 4. random intervals: the SQL as-of read and the in-memory index agree
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	prop := IndexGroup("PROP" + run)
	var random []*Membership
	seen := map[membershipKey]bool{}
	for len(random) < 300 {
		row := &Membership{Group: prop, Sid: int32(1 + rng.Intn(25)), StartMS: int64(rng.Intn(200)) * day}
		if seen[row.key()] {
			continue
		}
		seen[row.key()] = true
		if rng.Intn(4) > 0 {
			row.EndMS = row.StartMS + int64(1+rng.Intn(60))*day
		}
		random = append(random, row)
	}
	if err := q.SaveMemberships(ctx, random); err != nil {
		t.Fatal(err)
	}
	idx, err := LoadMembershipIndex(ctx, q, prop, SectorPrefix("T"+run))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(idx.Groups(), []string{prop, sector, other}) || idx.Len() != 302 {
		t.Fatalf("index groups = %v len=%d", idx.Groups(), idx.Len())
	}
	for i := 0; i < 40; i++ {
		at := int64(rng.Intn(270))*day + int64(rng.Intn(3)-1)
		fromSQL, err := q.MembersAt(ctx, prop, at)
		if err != nil {
			t.Fatal(err)
		}
		if fromIdx := idx.MembersAt(prop, at); !slices.Equal(fromSQL, fromIdx) {
			t.Fatalf("at %d: SQL %v, index %v", at, fromSQL, fromIdx)
		}
	}
	if code, ok := idx.GroupCode(SectorPrefix("T"+run), 12, 6*day); !ok || code != "801020.SI" {
		t.Fatalf("sector of sid 12 = %q %v", code, ok)
	}

	// 5. incremental sync of a snapshot source: the second sync asks only for the tail
	src := &memFakeSource{snapshot: true, snaps: []*banexg.GroupSnapshot{
		memSnap(100*day, "A", 0.5, "B", 0.5),
		memSnap(130*day, "A", 0.6, "C", 0.4),
	}}
	sids := map[string]int32{"A": 21, "B": 22, "C": 23, "D": 24}
	resolve := func(symbol string) int32 { return sids[symbol] }
	synced := IndexGroup("SYNC" + run)
	res, err := syncMembership(ctx, q, src, "fake"+run, resolve, synced, 140*day)
	if err != nil || !res.Snapshot || res.SinceMS != 0 || res.Fetched != 4 || res.Written != 4 {
		t.Fatalf("first sync = %+v err=%v", res, err)
	}
	want := []Membership{
		{Group: synced, Sid: 21, StartMS: 100 * day, EndMS: 130 * day, Weight: 0.5},
		{Group: synced, Sid: 21, StartMS: 130 * day, Weight: 0.6},
		{Group: synced, Sid: 22, StartMS: 100 * day, EndMS: 130 * day, Weight: 0.5},
		{Group: synced, Sid: 23, StartMS: 130 * day, Weight: 0.4},
	}
	if got := memList(t, q, synced); !reflect.DeepEqual(got, want) {
		t.Fatalf("after the first sync = %+v", got)
	}
	state, err := q.GetMembershipSync(ctx, synced, "fake"+run)
	if err != nil || state == nil || state.ThroughMS != 140*day || state.SnapshotMS != 130*day {
		t.Fatalf("watermark = %+v err=%v", state, err)
	}
	src.snaps = append(src.snaps, memSnap(160*day, "A", 0.6, "D", 0.4, "ZZ", 0.1))
	res, err = syncMembership(ctx, q, src, "fake"+run, resolve, synced, 170*day)
	if err != nil || res.SinceMS != 130*day+1 || res.Fetched != 3 || res.Written != 2 || !slices.Equal(res.Unknown, []string{"ZZ"}) {
		t.Fatalf("second sync = %+v err=%v", res, err)
	}
	if len(src.calls) != 2 || src.calls[1] != [2]int64{130*day + 1, 170 * day} {
		t.Fatalf("source calls = %v", src.calls)
	}
	if got, _ := q.MembersAt(ctx, synced, 165*day); !slices.Equal(got, []int32{21, 24}) {
		t.Fatalf("members after the second sync = %v", got)
	}
	if got, _ := q.MembersAt(ctx, synced, 159*day); !slices.Equal(got, []int32{21, 23}) {
		t.Fatalf("members before the third snapshot = %v", got)
	}
	// nothing new: nothing written but the watermark
	res, err = syncMembership(ctx, q, src, "fake"+run, resolve, synced, 171*day)
	if err != nil || res.Written != 0 || res.Fetched != 0 {
		t.Fatalf("third sync = %+v err=%v", res, err)
	}
}

// memFakeSource is a banexg.ConstituentFetcher over fixed data that records the ranges it is asked for.
type memFakeSource struct {
	snapshot  bool
	snaps     []*banexg.GroupSnapshot
	intervals []*banexg.GroupMember
	calls     [][2]int64
	err       *errs.Error
}

func memSnap(timeMS int64, pairs ...any) *banexg.GroupSnapshot {
	snap := &banexg.GroupSnapshot{Time: timeMS}
	for i := 0; i < len(pairs); i += 2 {
		snap.Members = append(snap.Members, &banexg.GroupMember{Symbol: pairs[i].(string), Weight: pairs[i+1].(float64)})
	}
	return snap
}

func (s *memFakeSource) FetchGroups(string, map[string]interface{}) ([]*banexg.GroupInfo, *errs.Error) {
	return nil, nil
}

func (s *memFakeSource) FetchConstituents(group string, since, until int64, _ map[string]interface{}) (*banexg.Constituents, *errs.Error) {
	s.calls = append(s.calls, [2]int64{since, until})
	if s.err != nil {
		return nil, s.err
	}
	res := &banexg.Constituents{Group: group, Snapshot: s.snapshot}
	for _, snap := range s.snaps {
		if snap.Time >= since && snap.Time <= until {
			res.Snapshots = append(res.Snapshots, snap)
		}
	}
	for _, item := range s.intervals {
		if item.Start <= until && (item.End == 0 || item.End >= since) {
			res.Intervals = append(res.Intervals, item)
		}
	}
	return res, nil
}
