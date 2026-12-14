package readmodel

import (
	"encoding/json"
	"math"
	"reflect"
	"testing"

	"github.com/banbox/banbot/orm"
)

func TestBuildBarCoverage(t *testing.T) {
	spans := []*orm.SRange{
		{StartMs: 100, StopMs: 300, HasData: true},
		{StartMs: 250, StopMs: 400, HasData: true}, // overlaps: merged
		{StartMs: 400, StopMs: 500, HasData: false},
		{StartMs: 450, StopMs: 520, HasData: true}, // data wins over the checked-empty span it overlaps
		{StartMs: 900, StopMs: 1000, HasData: false},
	}
	got := buildBarCoverage(7, "1m", 50, 1100, spans)
	want := &BarCoverage{Sid: 7, Timeframe: "1m", StartMs: 50, EndMs: 1100,
		Covered: []Span{{100, 400}, {450, 520}},
		Empty:   []Span{{400, 450}, {900, 1000}},
		Gaps:    []Span{{50, 100}, {520, 900}, {1000, 1100}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("coverage = %+v\nwant      %+v", got, want)
	}
	// clipped to a window inside spans
	got = buildBarCoverage(7, "1m", 200, 420, spans)
	if !reflect.DeepEqual(got.Covered, []Span{{200, 400}}) || !reflect.DeepEqual(got.Empty, []Span{{400, 420}}) || len(got.Gaps) != 0 {
		t.Fatalf("clipped coverage = %+v", got)
	}
	// nothing stored: the whole window is a gap, and lists are never null
	got = buildBarCoverage(7, "1m", 10, 20, nil)
	if !reflect.DeepEqual(got.Gaps, []Span{{10, 20}}) || got.Covered == nil || got.Empty == nil {
		t.Fatalf("empty coverage = %+v", got)
	}
	// an open start begins at the first stored span
	got = buildBarCoverage(7, "1m", 0, 600, spans[:1])
	if got.StartMs != 100 || !reflect.DeepEqual(got.Gaps, []Span{{300, 600}}) {
		t.Fatalf("open start = %+v", got)
	}
}

func TestTimeCursor(t *testing.T) {
	if n, ok, err := parseTimeCursor(""); n != 0 || ok || err != nil {
		t.Fatalf("empty = %d %v %v", n, ok, err)
	}
	if n, ok, err := parseTimeCursor("v1.1767839340000"); n != 1767839340000 || !ok || err != nil {
		t.Fatalf("cursor = %d %v %v", n, ok, err)
	}
	for _, bad := range []string{"1767839340000", "v1.", "v1.-5", "v1.0", "x.7"} {
		if _, _, err := parseTimeCursor(bad); err == nil {
			t.Errorf("%q parsed", bad)
		}
	}
}

// TestBarPageJSON pins the JSON of a page: items are {time_ms, end_ms, values}, NULL and non-finite numbers are
// null, lists are never null.
func TestBarPageJSON(t *testing.T) {
	page := &BarPage{Sid: 7, Symbol: "600519.SH", Timeframe: "1d", Adjust: AdjustPre, AnchorMs: 5, Columns: []string{"open", "close", "x"},
		Items: []*orm.DataSeries{{TimeMS: 1000, EndMS: 2000, Values: map[string]any{"open": 1.5, "close": math.NaN(), "x": nil}}}, Next: "v1.2000"}
	raw, err := json.Marshal(page)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"sid":7,"symbol":"600519.SH","timeframe":"1d","adjust":"pre","anchor_ms":5,"columns":["open","close","x"],` +
		`"items":[{"time_ms":1000,"end_ms":2000,"values":{"close":null,"open":1.5,"x":null}}],"next":"v1.2000"}`
	if string(raw) != want {
		t.Fatalf("page JSON\n got %s\nwant %s", raw, want)
	}
	raw, _ = json.Marshal(&BarPage{})
	if string(raw) != `{"sid":0,"symbol":"","timeframe":"","adjust":"","anchor_ms":0,"columns":[],"items":[],"next":""}` {
		t.Fatalf("empty page JSON %s", raw)
	}
}
