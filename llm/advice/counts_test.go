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

// The row that says what review.apply did is neither a refused entry nor a second review.
func TestCountsLeaveOutAppliedRows(t *testing.T) {
	store, err := OpenStore(t.Context(), filepath.Join(t.TempDir(), "advice.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := store.Begin(t.Context(), Record{Point: Point{Kind: KindEntry, Account: "acc"}, ID: "r", Identity: "a", Status: StatusOK}); err != nil {
		t.Fatal(err)
	}
	rows := []Outcome{{ID: "r/r", RecordID: "r", AtMS: 100, Act: EffectBlocked, Hypothetical: true, Trigger: "entry"},
		{ID: "r/a", RecordID: "r", AtMS: 200, Act: EffectBlocked, Trigger: TriggerApply},
		{ID: "r/x", RecordID: "r", AtMS: 200, Act: EffectDropped, Reason: "expired_order_closed", Trigger: TriggerApply}}
	if err := store.AddOutcomes(t.Context(), rows, nil); err != nil {
		t.Fatal(err)
	}
	day, err := store.CountsSince(t.Context(), "a", "acc", 0, 10)
	if err != nil || len(day.ByReason) != 0 || len(day.Refused) != 0 || day.Reviews[EffectBlocked] != 1 || day.Reviews[EffectDropped] != 0 {
		t.Fatalf("day: %+v %v", day, err)
	}
	if got, err := store.Outcomes(t.Context(), Query{}, 0); err != nil || len(got) != 3 {
		t.Fatal(got, err)
	}
	// only the row of an application may say that nothing was done
	if err := store.AddOutcomes(t.Context(), []Outcome{{ID: "y", RecordID: "r", Act: EffectDropped, Trigger: "entry", Hypothetical: true}}, nil); err == nil {
		t.Fatal("a dropped review row")
	}
}
