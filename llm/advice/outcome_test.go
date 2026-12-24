package advice

import (
	"path/filepath"
	"testing"
)

func TestOutcomes(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "advice.sqlite")
	s, err := OpenStore(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range []Record{
		{ID: "r1", Point: Point{Kind: KindPosture, Account: "a"}, AskedMS: 1000, Status: StatusOK, Charge: Usage{1, 10, 0.5}},
		{ID: "r2", Point: Point{Kind: KindPosture, Account: "a"}, AskedMS: 2000, Status: StatusOK, Charge: Usage{1, 20, 0}},
		{ID: "r3", Point: Point{Kind: KindPosture, Account: "b"}, AskedMS: 3000, Status: StatusOK, Charge: Usage{1, 40, 0}},
	} {
		if err := s.Begin(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	reduced := Outcome{ID: "e2", RecordID: "r1", AtMS: 1200, Instrument: "m@BTC", Side: SideShort, Act: EffectReduced, Ratio: 0.5, Hypothetical: true}
	rows := []Outcome{
		{ID: "e1", RecordID: "r1", AtMS: 1100, Instrument: "m@BTC", Side: SideLong, Act: EffectPassed, Ratio: 1},
		reduced,
		{ID: "e3", RecordID: "r2", AtMS: 2100, Side: SideLong, Act: EffectBlocked, Reason: "advice_direction"},
		{ID: "e4", RecordID: "r3", AtMS: 3100, Side: SideLong, Act: EffectPassed, Ratio: 1},
	}
	if err := s.AddOutcomes(ctx, rows, map[string]OrderRef{"e1": {ID: "11", HistoryKey: "k11"}, "unknown": {ID: "12"}}); err != nil {
		t.Fatal(err)
	}
	changed := rows[0]
	changed.Act = EffectBlocked
	if err := s.AddOutcomes(ctx, []Outcome{changed}, map[string]OrderRef{"e1": {ID: "99", HistoryKey: "k99"}, "e2": {ID: "22"}}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if s, err = OpenStore(ctx, path); err != nil { // the table survives a restart
		t.Fatal(err)
	}
	defer s.Close()
	got, err := s.Outcomes(ctx, Query{Account: "a"}, 0)
	if err != nil || len(got) != 3 || got[0].ID != "e3" || got[2].ID != "e1" {
		t.Fatalf("%+v %v", got, err)
	}
	reduced.OrderRef.ID = "22"
	if got[1] != reduced {
		t.Errorf("%+v", got[1])
	}
	if got[2].OrderRef != (OrderRef{"11", "k11"}) || got[2].Act != EffectPassed {
		t.Errorf("a stored row was replaced: %+v", got[2])
	}
	if got, err = s.Outcomes(ctx, Query{Account: "a", Newest: true, Limit: 1}, 0); err != nil || len(got) != 1 || got[0].RecordID != "r2" {
		t.Errorf("of the newest record: %+v %v", got, err)
	}
	if got, err = s.Outcomes(ctx, Query{}, 2); err != nil || len(got) != 2 || got[0].ID != "e4" {
		t.Errorf("newest two: %+v %v", got, err)
	}
	for _, bad := range []Outcome{{RecordID: "r1", Act: EffectPassed}, {ID: "x", Act: EffectPassed}, {ID: "x", RecordID: "r1", Act: EffectExited}} {
		if err := s.AddOutcomes(ctx, []Outcome{bad}, nil); err == nil {
			t.Errorf("stored %+v", bad)
		}
	}
	if u, err := s.AccountUsage(ctx, "a", 0); err != nil || u != (Usage{2, 30, 0.5}) {
		t.Errorf("usage of a: %+v %v", u, err)
	}
	if u, err := s.Usage(ctx, 0); err != nil || u.Calls != 3 || u.Tokens != 70 {
		t.Errorf("usage of all: %+v %v", u, err)
	}
}
