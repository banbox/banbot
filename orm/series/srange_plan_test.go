package series

import (
	"context"
	"errors"
	"math/rand"
	"reflect"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// planSRangesUpdate is the extracted pure step of updateSRangesQuest: it agrees with the brute-force reference
// model of the logic tests on random coverage.
func TestPlanSRangesUpdateMatchesReferenceModel(t *testing.T) {
	rnd := rand.New(rand.NewSource(7))
	for round := 0; round < 500; round++ {
		var spans []srangeSpan
		cursor := int64(rnd.Intn(5)) * 10
		for n := rnd.Intn(6); n > 0; n-- {
			start := cursor + int64(rnd.Intn(3))*10
			stop := start + int64(1+rnd.Intn(4))*10
			spans = append(spans, srangeSpan{StartMs: start, StopMs: stop, HasData: rnd.Intn(2) == 0})
			cursor = stop + int64(rnd.Intn(2))*10
		}
		startMs := int64(rnd.Intn(8)) * 10
		stopMs := startMs + int64(1+rnd.Intn(6))*10
		hasData := rnd.Intn(2) == 0
		want := computeSegsFromSpans(spans, startMs, stopMs, hasData)
		got := planSRangesUpdate(startMs, stopMs, hasData, spans)
		if len(got) != len(want) || (len(want) > 0 && !reflect.DeepEqual(got, want)) {
			t.Fatalf("round %d spans=%v window=[%d,%d) hasData=%v\n got=%v\nwant=%v", round, spans, startMs, stopMs, hasData, got, want)
		}
	}
}

func sp(start, stop int64, hasData bool) srangeSpan {
	return srangeSpan{StartMs: start, StopMs: stop, HasData: hasData}
}

func TestPlanSRangesWithHoles(t *testing.T) {
	cases := []struct {
		name        string
		start, stop int64
		holes       []orm.MSRange
		spans       []srangeSpan
		want        []srangeSpan
	}{
		{name: "no holes covers the window", start: 100, stop: 200, want: []srangeSpan{sp(100, 200, true)}},
		{name: "one hole splits the window", start: 100, stop: 200, holes: []orm.MSRange{{Start: 140, Stop: 160}},
			want: []srangeSpan{sp(100, 140, true), sp(140, 160, false), sp(160, 200, true)}},
		{name: "hole covering the window", start: 100, stop: 200, holes: []orm.MSRange{{Start: 50, Stop: 250}},
			want: []srangeSpan{sp(100, 200, false)}},
		{name: "holes outside the window or empty are ignored", start: 100, stop: 200,
			holes: []orm.MSRange{{Start: 10, Stop: 100}, {Start: 200, Stop: 300}, {Start: 150, Stop: 150}},
			want:  []srangeSpan{sp(100, 200, true)}},
		{name: "overhang of stored spans is kept", start: 100, stop: 200, holes: []orm.MSRange{{Start: 120, Stop: 130}},
			spans: []srangeSpan{{StartMs: 50, StopMs: 150, HasData: true}, {StartMs: 190, StopMs: 260, HasData: false}},
			want:  []srangeSpan{sp(50, 120, true), sp(120, 130, false), sp(130, 200, true), sp(200, 260, false)}},
		{name: "same-state overhang merges with the window", start: 100, stop: 200,
			spans: []srangeSpan{{StartMs: 80, StopMs: 120, HasData: true}, {StartMs: 180, StopMs: 230, HasData: true}},
			want:  []srangeSpan{sp(80, 230, true)}},
	}
	for _, c := range cases {
		got := planSRangesWithHoles(c.start, c.stop, c.holes, c.spans)
		if !reflect.DeepEqual(got, c.want) {
			t.Fatalf("%s:\n got=%v\nwant=%v", c.name, got, c.want)
		}
	}
}

// A coverage update that cannot read the stored spans writes nothing (no delete markers, no new rows): the
// update is retried by the caller, and a half-applied one would lose has_data regions.
func TestUpdateSRangesQuestReadFailureWritesNothing(t *testing.T) {
	readErr := errors.New("sranges read failed")
	execs := 0
	db := &ormtest.VisibilityDBStub{
		QueryX: func(string, ...interface{}) (pgx.Rows, error) { return nil, readErr },
		ExecX: func(string, ...interface{}) (pgconn.CommandTag, error) {
			execs++
			return pgconn.CommandTag{}, nil
		},
	}
	q := storagetest.TestQueries(t, db, true, storagetest.CompactWaitScript(1))
	if err := On(q).updateSRangesQuest(context.Background(), 7, "bar_crypto_1m", "1m", 100, 200, true); !errors.Is(err, readErr) {
		t.Fatalf("update with unreadable spans = %v, want %v", err, readErr)
	}
	if err := On(q).updateSRangesWithHolesQuest(context.Background(), 7, "bar_crypto_1m", "1m", 100, 200,
		[]orm.MSRange{{Start: 120, Stop: 130}}); !errors.Is(err, readErr) {
		t.Fatalf("update-with-holes with unreadable spans = %v, want %v", err, readErr)
	}
	if execs != 0 {
		t.Fatalf("%d writes ran after the spans could not be read", execs)
	}
}
