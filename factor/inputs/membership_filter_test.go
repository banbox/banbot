package finputs

import (
	"slices"
	"testing"

	fcore "github.com/banbox/banbot/factor/core"

	"github.com/banbox/banbot/factor/core/coretest"
	fstore "github.com/banbox/banbot/factor/store"
	"github.com/banbox/banbot/orm/refdata"
)

func TestMembershipUniversePointInTime(t *testing.T) {
	index := refdata.IndexGroup("TEST300")
	risk := refdata.FlagGroup("risk_warning")
	members := refdata.NewMembershipIndex([]*refdata.Membership{
		{Group: index, Sid: 1},
		{Group: index, Sid: 2, StartMS: coretest.GridAt(3)},                            // added at grid 3
		{Group: index, Sid: 3, EndMS: coretest.GridAt(4)},                              // removed at grid 4
		{Group: risk, Sid: 1, StartMS: coretest.GridAt(5), EndMS: coretest.GridAt(6)},  // flagged during grid 5 only
		{Group: index, Sid: 4, StartMS: coretest.GridAt(2), EndMS: coretest.GridAt(3)}, // a member at grid 2 only
	})
	sidMap := map[int32]string{1: "AAA", 2: "BBB", 3: "CCC", 4: "DDD", 5: "EEE"}
	all := []int32{1, 2, 3, 4, 5}
	base := fcore.Universe{Version: "u0", Investable: all, Reference: all, Tradable: all, Evaluation: all, Tracked: all}
	cfg, err := NormalizeRollingUniverseConfig(RollingUniverseConfig{Group: index, ExcludeGroups: []string{risk, " ", risk}})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Mode != "members" || !cfg.Enabled() || len(cfg.ExcludeGroups) != 1 {
		t.Fatalf("normalized members config: %+v", cfg)
	}
	selector, err := NewRollingUniverseSelector(cfg, base, sidMap, coretest.FinHour, "prices", "1h")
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
		universe, changed := selector.Select(coretest.GridAt(grid), alive, false)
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
		filtered := MembershipUniverse(base, members, cfg.MembershipFilter(), coretest.GridAt(grid))
		if !slices.Equal(filtered.Investable, want[grid]) || !slices.Equal(filtered.Tracked, all) || filtered.Static {
			t.Fatalf("grid %d: MembershipUniverse %+v", grid, filtered)
		}
	}
	// A dead candidate is never selected even while it is a member.
	universe, _ := selector.Select(coretest.GridAt(8), map[int32]bool{2: true}, false)
	if !slices.Equal(universe.Investable, []int32{2}) {
		t.Fatalf("alive filter: %v", universe.Investable)
	}

	// Liquidity ranking restricted to members: a constituent that leaves between reconstitutions leaves at once.
	ranked, err := NewRollingUniverseSelector(RollingUniverseConfig{TopN: 2, Group: index, LookbackBars: 2, MinAgeBars: -1, ReconstituteBars: 100}, base, sidMap, coretest.FinHour, "prices", "1h")
	if err != nil {
		t.Fatal(err)
	}
	if err = ranked.SetMembership(members); err != nil {
		t.Fatal(err)
	}
	observe := func(grid int) {
		var records []fstore.VersionRecord
		for _, sid := range all {
			records = append(records, coretest.NewRecord(sid, coretest.GridAt(grid), map[string]any{"close": 1.0, "volume": float64(10 * sid), "quote": float64(10 * sid)}))
		}
		ranked.Observe(records, coretest.GridAt(grid), coretest.GridAt(grid), 0)
	}
	observe(1)
	universe, _ = ranked.Select(coretest.GridAt(1), alive, false)
	if !slices.Equal(universe.Investable, []int32{1, 3}) { // sid 5 trades most but is not a member
		t.Fatalf("ranked members at grid 1: %v", universe.Investable)
	}
	for grid := 2; grid <= 4; grid++ {
		observe(grid)
		universe, _ = ranked.Select(coretest.GridAt(grid), alive, false)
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
