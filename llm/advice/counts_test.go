package advice

import (
	"path/filepath"
	"testing"
)

// Counts name run and account: another bot with the same account name and another account see nothing.
func TestCountsBelongToRunAndAccount(t *testing.T) {
	store, err := OpenStore(t.Context(), filepath.Join(t.TempDir(), "advice.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	var rows []Outcome
	for _, r := range []struct{ id, identity, account string }{{"mine", "a", "acc"}, {"bot", "b", "acc"}, {"other", "a", "foreign"}} {
		if err := store.Begin(t.Context(), Record{Point: Point{Kind: KindPosture, Account: r.account}, ID: r.id, Identity: r.identity, Status: StatusOK}); err != nil {
			t.Fatal(err)
		}
		rows = append(rows, Outcome{ID: r.id + "1", RecordID: r.id, AtMS: 100, Instrument: "x", Side: SideLong, Act: EffectBlocked, Reason: "advice_stale", Count: 3},
			Outcome{ID: r.id + "2", RecordID: r.id, AtMS: 200, Instrument: "x", Side: SideShort, Act: EffectBlocked, Reason: "advice_direction"})
	}
	if err := store.AddOutcomes(t.Context(), rows, nil); err != nil {
		t.Fatal(err)
	}
	effects, err := store.EffectCounts(t.Context(), "a", "acc", []string{"mine", "bot", "other"})
	if err != nil || len(effects) != 1 || effects[0] != (EffectCount{"mine", EffectBlocked, 4}) {
		t.Fatalf("effects: %v %v", effects, err)
	}
	day, err := store.CountsSince(t.Context(), "a", "acc", 150, 1)
	if err != nil || len(day.ByReason) != 1 || day.ByReason["advice_direction"] != 1 || len(day.Refused) != 1 || day.More || day.Earlier {
		t.Fatalf("day: %+v %v", day, err)
	}
	day, err = store.CountsSince(t.Context(), "a", "acc", 50, 1)
	if err != nil || day.ByReason["advice_stale"] != 3 || len(day.Refused) != 1 || day.Refused[0].RecordID != "mine" || !day.More {
		t.Fatalf("day: %+v %v", day, err)
	}
}
