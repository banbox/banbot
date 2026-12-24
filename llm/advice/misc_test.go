package advice

import (
	"encoding/json"
	"math"
	"testing"
	"time"
)

func TestFreeze(t *testing.T) {
	a, err := Snapshot{AsOfMS: 1, Market: map[string]any{"b": 1, "a": []any{nil, true, "x", json.Number("2.5")}}}.Freeze()
	if err != nil {
		t.Fatal(err)
	}
	b, _ := Snapshot{AsOfMS: 1, Market: map[string]any{"a": []any{nil, true, "x", 2.5}, "b": int64(1)}}.Freeze()
	if string(a.JSON) != string(b.JSON) || a.MarketHash != b.MarketHash {
		t.Fatalf("not canonical: %s %s", a.JSON, b.JSON)
	}
	deep := map[string]any{}
	deep["self"] = deep
	for name, v := range map[string]any{
		"nan": math.NaN(), "inf": []float64{math.Inf(1)}, "number": json.Number("NaN"), "struct": struct{}{},
		"pointer": new(int), "time": time.Time{}, "bytes": []byte("x"), "int keys": map[int]any{1: 1}, "cycle": deep,
	} {
		if _, err := (Snapshot{Account: map[string]any{"v": v}}).Freeze(); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
}

// Changing a prompt requires a new version: update the version and this hash together.
func TestPrompts(t *testing.T) {
	want := map[Kind]string{
		KindPosture: "49e589f87dfd6b2a", KindEntry: "f66ebe292dacf76f",
		KindExit: "59660dd93905779d", KindPropose: "6ab5da3353853e95",
	}
	for kind := range want {
		p, ok := PromptFor(kind)
		if !ok || p.Version != promptVersions[kind] || p.ID != string(kind) {
			t.Fatalf("%s: %+v", kind, p)
		}
		if got := hashHex([]byte(p.System))[:16]; got != want[kind] {
			t.Errorf("%s prompt hash %s changed; bump promptVersions", kind, got)
		}
	}
	if _, ok := PromptFor("x"); ok {
		t.Fatal("unknown kind")
	}
}

func TestPointKey(t *testing.T) {
	a := Point{Kind: KindEntry, Policy: `a","b`, Instrument: "c"}
	b := Point{Kind: KindEntry, Policy: "a", Instrument: `b","c`}
	if a.Key() == b.Key() {
		t.Fatal("ambiguous key")
	}
}

func TestULID(t *testing.T) {
	a, b := newULID(time.UnixMilli(1)), newULID(time.UnixMilli(1<<47))
	if len(a) != 26 || a[:10] != "0000000001" || a >= b {
		t.Fatal(a, b)
	}
}

func TestScore(t *testing.T) {
	r := Score([]Scored{{0.9, 1}, {0.9, -1}, {1, 2}, {0.1, 0}, {2, 1}, {0.5, math.NaN()}})
	if r.Samples != 4 || r.Skipped != 2 || r.Hits != 2 || r.HitRate != 0.5 || r.Buckets[9].Count != 3 || r.Buckets[9].Hits != 2 ||
		math.Abs(r.Brier-(0.01+0.81+0+0.01)/4) > 1e-12 || math.Abs(r.Buckets[9].MeanConfidence-2.8/3) > 1e-12 || r.Buckets[1].Count != 1 {
		t.Fatalf("%+v", r)
	}
	if e := Score(nil); e.Samples != 0 || e.HitRate != 0 || e.Brier != 0 {
		t.Fatalf("%+v", e)
	}
}
