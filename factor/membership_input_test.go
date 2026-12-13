package factor

import (
	"fmt"
	"math"
	"slices"
	"testing"

	"github.com/banbox/banbot/orm/refdata"
)

func gridAt(i int) int64 { return finTestBase + int64(i)*finTestHour }

// priceSnapshots builds hourly snapshots 1..n whose close is given per grid and instrument.
func priceSnapshots(t testing.TB, n int, closeOf func(grid int, sid int32) float64, sids ...int32) []*Snapshot {
	t.Helper()
	out := make([]*Snapshot, n)
	for i := range out {
		values := make(map[int32]map[string]any, len(sids))
		for _, sid := range sids {
			values[sid] = map[string]any{"close": closeOf(i+1, sid)}
		}
		out[i] = testSnapshot(t, gridAt(i+1), values)
	}
	return out
}

func TestMemberLeafAndSectorNeutralAcrossMembershipChange(t *testing.T) {
	index := refdata.IndexGroup("TEST300")
	flag := refdata.FlagGroup("risk_warning")
	members := refdata.NewMembershipIndex([]*refdata.Membership{
		{Group: index, Sid: 1, StartMS: gridAt(3), EndMS: gridAt(6)}, // joins at grid 3, leaves at grid 6
		{Group: index, Sid: 2, StartMS: 0, EndMS: 0},
		{Group: flag, Sid: 2, StartMS: gridAt(2), EndMS: gridAt(4)},
		{Group: refdata.SectorGroup("SW", "A"), Sid: 1},
		{Group: refdata.SectorGroup("SW", "A"), Sid: 2, EndMS: gridAt(5)}, // reclassified A -> B at grid 5
		{Group: refdata.SectorGroup("SW", "B"), Sid: 2, StartMS: gridAt(5)},
		{Group: refdata.SectorGroup("SW", "B"), Sid: 3},
		{Group: refdata.SectorGroup("SW", "B"), Sid: 4},
		// sid 5 has no classification
	})
	price := Field("prices", "close", "1h")
	plan, err := New().
		Add("in_index", IndexMember("TEST300", "1h")).
		Add("flagged", FlagMember("risk_warning", "1h")).
		Add("z", SectorZScoreBy(price, "SW")).
		Add("demean", SectorDemeanBy(price, "SW")).
		Add("pct", SectorPctRankBy(price, "SW")).
		Add("rank", SectorRankBy(price, "SW")).
		Compile()
	if err != nil {
		t.Fatal(err)
	}
	closeOf := func(_ int, sid int32) float64 { return []float64{0, 10, 20, 40, 80, 7}[sid] }
	snapshots := priceSnapshots(t, 7, closeOf, 1, 2, 3, 4, 5)
	side := SideInputs{Membership: members}
	frames := sessionFrames(t, plan, side, snapshots)
	batch, err := plan.BatchWith(snapshots, len(snapshots), side)
	if err != nil {
		t.Fatal(err)
	}
	requireSameFrames(t, frames, batch, "batch")

	for i, frame := range frames {
		grid := i + 1
		wantIn := 0.0
		if grid >= 3 && grid < 6 {
			wantIn = 1
		}
		if got := frame.Values["in_index"][1]; got.Validity != Valid || got.Value != wantIn {
			t.Fatalf("grid %d: index membership of sid 1 = %v, want %v", grid, got, wantIn)
		}
		wantFlag := 0.0
		if grid >= 2 && grid < 4 {
			wantFlag = 1
		}
		if got := frame.Values["flagged"][2]; got.Validity != Valid || got.Value != wantFlag {
			t.Fatalf("grid %d: flag of sid 2 = %v, want %v", grid, got, wantFlag)
		}
		groups := map[string][]int32{"A": {1, 2}, "B": {3, 4}}
		if grid >= 5 {
			groups = map[string][]int32{"A": {1}, "B": {2, 3, 4}}
		}
		for _, sids := range groups {
			mean := 0.0
			for _, sid := range sids {
				mean += closeOf(grid, sid)
			}
			mean /= float64(len(sids))
			variance := 0.0
			for _, sid := range sids {
				variance += (closeOf(grid, sid) - mean) * (closeOf(grid, sid) - mean)
			}
			deviation := math.Sqrt(variance / float64(len(sids)))
			sorted := slices.Clone(sids)
			slices.SortFunc(sorted, func(a, b int32) int { return int(closeOf(grid, a) - closeOf(grid, b)) })
			for _, sid := range sids {
				wantZ := 0.0
				if deviation > 0 {
					wantZ = (closeOf(grid, sid) - mean) / deviation
				}
				if got := frame.Values["z"][sid]; got.Validity != Valid || math.Abs(got.Value-wantZ) > 1e-12 {
					t.Fatalf("grid %d sid %d: sector z-score %v, want %v", grid, sid, got, wantZ)
				}
				if got := frame.Values["demean"][sid]; got.Validity != Valid || math.Abs(got.Value-(closeOf(grid, sid)-mean)) > 1e-12 {
					t.Fatalf("grid %d sid %d: sector demean %v", grid, sid, got)
				}
				position := float64(slices.Index(sorted, sid))
				wantPct := 0.5
				if len(sids) > 1 {
					wantPct = position / float64(len(sids)-1)
				}
				if got := frame.Values["rank"][sid]; got.Validity != Valid || got.Value != position {
					t.Fatalf("grid %d sid %d: sector rank %v, want %v", grid, sid, got, position)
				}
				if got := frame.Values["pct"][sid]; got.Validity != Valid || math.Abs(got.Value-wantPct) > 1e-12 {
					t.Fatalf("grid %d sid %d: sector pct rank %v, want %v", grid, sid, got, wantPct)
				}
			}
		}
		for _, name := range []string{"z", "demean", "pct", "rank"} {
			if got := frame.Values[name][5]; got.Validity != Missing {
				t.Fatalf("grid %d: unclassified instrument %s = %v", grid, name, got)
			}
		}
	}
	session, _ := NewSession(plan)
	if _, err = session.Evaluate(snapshots[0]); err == nil {
		t.Fatal("a plan reading membership must not evaluate without a membership input")
	}
	// The built-in classification keeps its operators and identity; a scheme is a different node.
	builtIn, _ := New().Add("x", SectorZScore(price)).Compile()
	sameBuiltIn, _ := New().Add("x", SectorZScoreBy(price, "")).Compile()
	scheme, _ := New().Add("x", SectorZScoreBy(price, "SW")).Compile()
	if builtIn.Hash() != sameBuiltIn.Hash() || builtIn.Hash() == scheme.Hash() {
		t.Fatal("sector scheme must be part of the node identity and the empty scheme the built-in one")
	}
}

func TestMembershipUniversePointInTime(t *testing.T) {
	index := refdata.IndexGroup("TEST300")
	risk := refdata.FlagGroup("risk_warning")
	members := refdata.NewMembershipIndex([]*refdata.Membership{
		{Group: index, Sid: 1},
		{Group: index, Sid: 2, StartMS: gridAt(3)},                   // added at grid 3
		{Group: index, Sid: 3, EndMS: gridAt(4)},                     // removed at grid 4
		{Group: risk, Sid: 1, StartMS: gridAt(5), EndMS: gridAt(6)},  // flagged during grid 5 only
		{Group: index, Sid: 4, StartMS: gridAt(2), EndMS: gridAt(3)}, // a member at grid 2 only
	})
	sidMap := map[int32]string{1: "AAA", 2: "BBB", 3: "CCC", 4: "DDD", 5: "EEE"}
	all := []int32{1, 2, 3, 4, 5}
	base := Universe{Version: "u0", Investable: all, Reference: all, Tradable: all, Evaluation: all, Tracked: all}
	cfg, err := NormalizeRollingUniverseConfig(RollingUniverseConfig{Group: index, ExcludeGroups: []string{risk, " ", risk}})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Mode != "members" || !cfg.Enabled() || len(cfg.ExcludeGroups) != 1 {
		t.Fatalf("normalized members config: %+v", cfg)
	}
	selector, err := NewRollingUniverseSelector(cfg, base, sidMap, finTestHour, "prices", "1h")
	if err != nil {
		t.Fatal(err)
	}
	alive := map[int32]bool{1: true, 2: true, 3: true, 4: true, 5: true}
	if err = selector.SetMembership(nil); err == nil {
		t.Fatal("a group filter without a membership input must be rejected")
	}
	if err = selector.SetMembership(members); err != nil {
		t.Fatal(err)
	}
	if selector.NominalSize() != 5 {
		t.Fatalf("nominal size %d", selector.NominalSize())
	}
	want := map[int][]int32{1: {1, 3}, 2: {1, 3, 4}, 3: {1, 2, 3}, 4: {1, 2}, 5: {2}, 6: {1, 2}, 7: {1, 2}}
	previous := ""
	for grid := 1; grid <= 7; grid++ {
		universe, changed := selector.Select(gridAt(grid), alive, false)
		if !slices.Equal(universe.Investable, want[grid]) || !slices.Equal(universe.Reference, want[grid]) {
			t.Fatalf("grid %d: investable %v, want %v", grid, universe.Investable, want[grid])
		}
		if !slices.Equal(universe.Tracked, all) {
			t.Fatalf("grid %d: instruments outside the group stay tracked: %v", grid, universe.Tracked)
		}
		if changed != (universe.Version != previous) {
			t.Fatalf("grid %d: change flag %v does not follow the version", grid, changed)
		}
		previous = universe.Version
		filtered := MembershipUniverse(base, members, cfg.MembershipFilter(), gridAt(grid))
		if !slices.Equal(filtered.Investable, want[grid]) || !slices.Equal(filtered.Tracked, all) || filtered.Static {
			t.Fatalf("grid %d: MembershipUniverse %+v", grid, filtered)
		}
	}
	// A dead candidate is never selected even while it is a member.
	universe, _ := selector.Select(gridAt(8), map[int32]bool{2: true}, false)
	if !slices.Equal(universe.Investable, []int32{2}) {
		t.Fatalf("alive filter: %v", universe.Investable)
	}

	// Liquidity ranking restricted to members: a constituent that leaves between reconstitutions leaves at once.
	ranked, err := NewRollingUniverseSelector(RollingUniverseConfig{TopN: 2, Group: index, LookbackBars: 2, MinAgeBars: -1, ReconstituteBars: 100}, base, sidMap, finTestHour, "prices", "1h")
	if err != nil {
		t.Fatal(err)
	}
	if err = ranked.SetMembership(members); err != nil {
		t.Fatal(err)
	}
	observe := func(grid int) {
		var records []VersionRecord
		for _, sid := range all {
			records = append(records, testRecord(sid, gridAt(grid), map[string]any{"close": 1.0, "volume": float64(10 * sid), "quote": float64(10 * sid)}))
		}
		ranked.Observe(records, gridAt(grid), gridAt(grid), 0)
	}
	observe(1)
	universe, _ = ranked.Select(gridAt(1), alive, false)
	if !slices.Equal(universe.Investable, []int32{1, 3}) { // sid 5 trades most but is not a member
		t.Fatalf("ranked members at grid 1: %v", universe.Investable)
	}
	for grid := 2; grid <= 4; grid++ {
		observe(grid)
		universe, _ = ranked.Select(gridAt(grid), alive, false)
	}
	if !slices.Equal(universe.Investable, []int32{1}) {
		t.Fatalf("a removed constituent must leave before the next reconstitution: %v", universe.Investable)
	}

	for name, bad := range map[string]RollingUniverseConfig{
		"members without group":   {Mode: "members"},
		"members with top_n":      {Mode: "members", Group: index, TopN: 5},
		"static with group":       {Mode: "static", Group: index},
		"members with a schedule": {Mode: "members", Group: index, Schedule: "daily"},
	} {
		if _, err := NormalizeRollingUniverseConfig(bad); err == nil {
			t.Fatalf("%s: expected an error", name)
		}
	}
	if plain, err := NormalizeRollingUniverseConfig(RollingUniverseConfig{}); err != nil || plain.Enabled() {
		t.Fatalf("an empty config stays disabled: %+v %v", plain, err)
	}
}

// staleSnapshots gives every instrument a current price bar and an as-of "quote" stream whose bars arrive only
// on the grids listed for it.
func staleSnapshots(t *testing.T, n int, quoteGrids map[int32][]int, maxAge int64) []*Snapshot {
	t.Helper()
	sids := make([]int32, 0, len(quoteGrids))
	for sid := range quoteGrids {
		sids = append(sids, sid)
	}
	slices.Sort(sids)
	out := make([]*Snapshot, n)
	for i := range out {
		grid := i + 1
		base := testSnapshot(t, gridAt(grid), map[int32]map[string]any{})
		spec := base.Spec()
		spec.Universe = Universe{Version: "universe-v1", Investable: sids, Reference: sids, Tradable: sids, Evaluation: sids, Static: true}
		spec.SIDMap = map[int32]string{}
		spec.Schemas["quotes"] = "schema-v1"
		spec.SourceVersions["quotes"] = "quotes-v1"
		var rows []VersionRecord
		var need []Requirement
		for _, sid := range sids {
			spec.SIDMap[sid] = fmt.Sprintf("S%d", sid)
			rows = append(rows, testRecord(sid, gridAt(grid), map[string]any{"close": float64(sid)}))
			need = append(need, Requirement{SID: sid, Source: "prices", TimeFrame: "1h", EventTime: gridAt(grid)})
			for _, g := range quoteGrids[sid] {
				row := testRecord(sid, gridAt(g), map[string]any{"close": float64(100*int(sid) + g)})
				row.Series.Source, row.SourceVersion = "quotes", "quotes-v1"
				rows = append(rows, row)
			}
			need = append(need, Requirement{SID: sid, Source: "quotes", TimeFrame: "1h", EventTime: gridAt(grid), AsOfLatest: true, MaxAge: maxAge})
		}
		snapshot, err := Freeze(spec, rows, need)
		if err != nil {
			t.Fatal(err)
		}
		out[i] = snapshot
	}
	return out
}

func TestStaleFlagAndFreshOnAsOfStream(t *testing.T) {
	maxAge := 10 * finTestHour
	quote := AsOfField("quotes", "close", "1h", "1h", maxAge)
	flag := StaleFlag("quotes", "1h", "1h", maxAge)
	plan, err := New().
		Add("quote", quote).
		Add("stale", flag).
		Add("rank_all", Rank(quote)).
		Add("rank_fresh", Rank(Fresh(quote, flag))).
		Compile()
	if err != nil {
		t.Fatal(err)
	}
	// sid 1 and 3 have a bar at every grid; sid 2 has none at grids 3 and 4 (its market is closed) and the bar
	// that ends at grid 6 is not yet there at grid 5.
	every := []int{1, 2, 3, 4, 5, 6}
	snapshots := staleSnapshots(t, 6, map[int32][]int{1: every, 2: {1, 2, 5, 6}, 3: every}, maxAge)
	frames := sessionFrames(t, plan, SideInputs{}, snapshots)
	batch, err := plan.Batch(snapshots, len(snapshots))
	if err != nil {
		t.Fatal(err)
	}
	requireSameFrames(t, frames, batch, "batch")
	for i, frame := range frames {
		grid := i + 1
		closed := grid == 3 || grid == 4
		wantQuote := float64(200 + grid)
		if closed {
			wantQuote = 202 // the last bar that ended at or before the grid
		}
		if got := frame.Values["quote"][2]; got.Validity != Valid || got.Value != wantQuote {
			t.Fatalf("grid %d: carried quote %v, want %v", grid, got, wantQuote)
		}
		wantStale := 0.0
		if closed {
			wantStale = 1
		}
		if got := frame.Values["stale"][2]; got.Validity != Valid || got.Value != wantStale {
			t.Fatalf("grid %d: stale flag %v, want %v", grid, got, wantStale)
		}
		if got := frame.Values["stale"][1]; got.Value != 0 {
			t.Fatalf("grid %d: a current bar is not stale: %v", grid, got)
		}
		// Carried values take part by default: 10x < 20x < 30x keeps the order 0, 1, 2.
		for sid, want := range map[int32]float64{1: 0, 2: 1, 3: 2} {
			if got := frame.Values["rank_all"][sid]; got.Validity != Valid || got.Value != want {
				t.Fatalf("grid %d sid %d: default rank %v, want %v", grid, sid, got, want)
			}
		}
		if closed {
			if got := frame.Values["rank_fresh"][2]; got.Validity != Stale {
				t.Fatalf("grid %d: a dropped stale value must be invalid as stale: %v", grid, got)
			}
			if a, b := frame.Values["rank_fresh"][1], frame.Values["rank_fresh"][3]; a.Value != 0 || b.Value != 1 {
				t.Fatalf("grid %d: fresh rank over the remaining instruments: %v %v", grid, a, b)
			}
		} else if got := frame.Values["rank_fresh"][2]; got.Validity != Valid || got.Value != 1 {
			t.Fatalf("grid %d: fresh rank %v", grid, got)
		}
	}
}
