package advice

import (
	"errors"
	"fmt"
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
		{ID: "r1", Point: Point{Kind: KindPosture, Account: "a"}, Identity: "bot|a", AskedMS: 1000, Status: StatusOK, Charge: Usage{Calls: 1, Tokens: 10, USD: 0.5}},
		{ID: "r2", Point: Point{Kind: KindPosture, Account: "a"}, Identity: "bot|a", AskedMS: 2000, Status: StatusOK, Charge: Usage{Calls: 1, Tokens: 20, USD: 0}},
		{ID: "r3", Point: Point{Kind: KindPosture, Account: "b"}, Identity: "bot|b", AskedMS: 3000, Status: StatusOK, Charge: Usage{Calls: 1, Tokens: 40, USD: 0}},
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
	changed.Act, changed.Ratio = EffectReduced, 0.5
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
	if err != nil || len(got) != 3 || got[0].Act != EffectBlocked || got[0].Count != 1 || got[2].ID != "e1" {
		t.Fatalf("%+v %v", got, err)
	}
	reduced.OrderRef.ID, reduced.LastMS, reduced.Count = "22", 1200, 1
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
	if u, err := s.RunUsage(ctx, "bot|a", 0); err != nil || u != (Usage{Calls: 2, Tokens: 30, USD: 0.5, EstimatedUSD: 0.5}) {
		t.Errorf("usage of a: %+v %v", u, err)
	}
	if u, err := s.Usage(ctx, 0); err != nil || u.Calls != 3 || u.Tokens != 70 {
		t.Errorf("usage of all: %+v %v", u, err)
	}
}

// Refusals that repeat share a row that counts them; everything that has an order, or may get one, has its own.
func TestOutcomesCollapseRefusals(t *testing.T) {
	ctx := t.Context()
	s, err := OpenStore(ctx, filepath.Join(t.TempDir(), "advice.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Begin(ctx, Record{ID: "r1", Point: Point{Kind: KindPosture, Account: "a"}, AskedMS: 1, Status: StatusOK}); err != nil {
		t.Fatal(err)
	}
	refused := Outcome{RecordID: "r1", Instrument: "m@BTC", Side: SideLong, Act: EffectBlocked, Reason: "advice_direction"}
	row := func(id string, at int64, change func(*Outcome)) Outcome {
		o := refused
		o.ID, o.AtMS = id, at
		if change != nil {
			change(&o)
		}
		return o
	}
	for _, batch := range [][]Outcome{
		{row("1", 100, nil), row("2", 200, nil)}, {row("3", 300, nil)},
		{row("4", 400, func(o *Outcome) { o.Side = SideShort }), row("5", 500, func(o *Outcome) { o.Instrument = "m@ETH" }), row("6", 600, func(o *Outcome) { o.Reason = "advice_scale_zero" })},
		{row("7", 700, func(o *Outcome) { o.Hypothetical = true }), row("8", 800, func(o *Outcome) { o.Hypothetical = true })},
		{row("9", 900, func(o *Outcome) { o.Act, o.Ratio, o.Reason = EffectPassed, 1, "" }), row("10", 1000, func(o *Outcome) { o.Act, o.Ratio, o.Reason = EffectPassed, 1, "" })},
	} {
		if err := s.AddOutcomes(ctx, batch, nil); err != nil {
			t.Fatal(err)
		}
	}
	got, err := s.Outcomes(ctx, Query{}, 0)
	if err != nil || len(got) != 8 {
		t.Fatalf("%d rows, %v: %+v", len(got), err, got)
	}
	if first := got[7]; first.AtMS != 100 || first.LastMS != 300 || first.Count != 3 {
		t.Errorf("shared row %+v", first)
	}
	for _, o := range got[:7] {
		if o.Count != 1 || o.LastMS != o.AtMS {
			t.Errorf("row of one entry %+v", o)
		}
	}
}

func TestPruneOutcomes(t *testing.T) {
	ctx := t.Context()
	s, err := OpenStore(ctx, filepath.Join(t.TempDir(), "advice.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for _, account := range []string{"a", "b"} {
		if err := s.Begin(ctx, Record{ID: "r" + account, Point: Point{Kind: KindPosture, Account: "a"}, Identity: "bot|" + account, AskedMS: 1, Status: StatusOK}); err != nil {
			t.Fatal(err)
		}
	}
	rows := []Outcome{{ID: "other", RecordID: "rb", AtMS: 1, Act: EffectPassed}, {ID: "limit", RecordID: "ra", AtMS: 1000, Act: EffectPassed},
		{ID: "x", RecordID: "ra", AtMS: 1, Act: EffectBlocked}, {ID: "x", RecordID: "ra", AtMS: 2000, Act: EffectBlocked}} // started long ago, still counting
	for i := range outcomePrune + 3 { // more than one transaction deletes
		rows = append(rows, Outcome{ID: fmt.Sprint("old", i), RecordID: "ra", AtMS: 999, Act: EffectPassed})
	}
	if err := s.AddOutcomes(ctx, rows, nil); err != nil {
		t.Fatal(err)
	}
	if n, err := s.PruneOutcomes(ctx, "bot|a", "a", 1000); err != nil || n != outcomePrune+3 {
		t.Fatalf("deleted %d, %v", n, err)
	}
	left, err := s.Outcomes(ctx, Query{}, 0)
	if err != nil || len(left) != 3 || left[0].ID != "limit" {
		t.Fatalf("left %+v, %v", left, err)
	}
	if recs, err := s.List(ctx, Query{}); err != nil || len(recs) != 2 {
		t.Fatalf("%d decisions, %v", len(recs), err)
	}
}

// A table made before refusals were counted gets the columns, its rows stand for one entry each.
func TestOutcomesUpgrade(t *testing.T) {
	ctx, path := t.Context(), filepath.Join(t.TempDir(), "advice.sqlite")
	s, err := OpenStore(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Begin(ctx, Record{ID: "r1", Point: Point{Kind: KindPosture, Account: "a"}, AskedMS: 1, Status: StatusOK}); err != nil {
		t.Fatal(err)
	}
	_, err = s.(*sqliteStore).db.Exec(`DROP TABLE outcomes; CREATE TABLE outcomes(id TEXT PRIMARY KEY, record_id TEXT NOT NULL, at_ms INTEGER NOT NULL,
 instrument TEXT NOT NULL, side TEXT NOT NULL, act TEXT NOT NULL, ratio REAL NOT NULL, reason TEXT NOT NULL, hypothetical INTEGER NOT NULL,
 order_id TEXT NOT NULL, history_key TEXT NOT NULL);
INSERT INTO outcomes VALUES('old','r1',7,'','long','passed',1,'',0,'5','k5');`)
	if err = errors.Join(err, s.Close()); err != nil {
		t.Fatal(err)
	}
	for range 2 { // the second start finds the columns
		if s, err = OpenStore(ctx, path); err != nil {
			t.Fatal(err)
		}
		got, err := s.Outcomes(ctx, Query{}, 0)
		if err != nil || len(got) != 1 || got[0].LastMS != 7 || got[0].Count != 1 || got[0].OrderRef != (OrderRef{"5", "k5"}) {
			t.Fatalf("%+v %v", got, err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
