package fcore

import (
	"testing"

	fstore "github.com/banbox/banbot/factor/store"
	"github.com/banbox/banbot/orm"
)

// Plan hashes, snapshot ids and Numeric digests are those of the single-package factor tree.
func TestPlanSnapshotAndNumericDigestsPinPreSplitIdentity(t *testing.T) {
	price := Field("prices", "close", "1h")
	plan, err := New().Add("m", Return(price, 3)).Add("r", PctRank(price)).Compile()
	if err != nil {
		t.Fatal(err)
	}
	if got, want := plan.Hash(), "12dc977b4769eacb9442d562337dde39cc1e5c5a62a0f695d97aee667cce93ef"; got != want {
		t.Fatalf("plan hash %s, want %s", got, want)
	}
	rec := fstore.VersionRecord{Series: orm.DataSeries{Source: "prices", Sid: 1, TimeMS: 9, EndMS: 10, Closed: true, TimeFrame: "1h", Values: map[string]any{"close": 1.5, "n": int16(3), "s": "x", "z": nil}}, EventTime: 10, Revision: 1, AvailableAt: 10, IngestedAt: 10, SourceVersion: "v1"}
	spec := SnapshotSpec{DecisionTime: 10, ReplayTime: 10, Universe: Universe{Version: "u", Investable: []int32{1}, Reference: []int32{1}, Tradable: []int32{1}, Evaluation: []int32{1}, Static: true}, SIDMap: map[int32]string{1: "A"}, Schemas: map[string]string{"prices": "s1"}, SourceVersions: map[string]string{"prices": "v1"}, VisibilityPolicy: "published-and-received"}
	snap, err := Freeze(spec, []fstore.VersionRecord{rec}, []Requirement{{SID: 1, Source: "prices", TimeFrame: "1h", EventTime: 10}})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := snap.ID(), "e9c6abddeaae7c22d21895e04e27cc0e4d4d917c4a050194332fc305e61d0406"; got != want {
		t.Fatalf("snapshot id %s, want %s", got, want)
	}
	for name, tc := range map[string]struct {
		value any
		want  string
	}{
		"snapshot spec": {spec, "bda7b989a97034c3de5687e50e43cd9d9f964c3de779af6dc9c3dd53a9e6ae9d"},
		"numeric":       {Numeric{Value: 1, Validity: Valid}, "6a71038c78a02c6d8ea99f8ebd404f89c24cc2a27bd2725c50b240ad80079d37"},
		"numeric slice": {[]Numeric{{Value: 1, Validity: Valid}}, "313eed7badb6b3a9420d55b3d32441d22ecf2b22ab23727929c75078914bd1ff"},
	} {
		got, err := fstore.ContentHash(tc.value)
		if err != nil || got != tc.want {
			t.Fatalf("%s: %s %v, want %s", name, got, err, tc.want)
		}
	}
}
