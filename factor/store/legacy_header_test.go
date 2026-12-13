package fstore

import (
	"testing"

	"github.com/banbox/banbot/orm"
)

// The digests are those of the single-package factor tree: type headers of moved types keep their former
// package identity (see legacyPkgPath), so persisted plan hashes, snapshot ids and replay digests stay valid.
func TestContentHashPinsPreSplitTypeHeaders(t *testing.T) {
	rec := VersionRecord{Series: orm.DataSeries{Source: "prices", Sid: 1, TimeMS: 9, EndMS: 10, Closed: true, TimeFrame: "1h", Values: map[string]any{"close": 1.5, "n": int16(3), "s": "x", "z": nil}}, EventTime: 10, Revision: 1, AvailableAt: 10, IngestedAt: 10, SourceVersion: "v1"}
	nested := rec
	nested.Series.Values = map[string]any{"nested": []any{int16(7), map[string]any{"a": 1}}}
	for name, tc := range map[string]struct {
		value any
		want  string
	}{
		"scalar record": {rec, "87de238b2b73f213f0f64fc9d778380042ee63f8bc772dbfc2eca1e5e29c742d"},
		"nested record": {nested, "de922bc64ca932452e4bd1fd73f4cfd59b3f5421c37f0caad8034dc02f027198"},
	} {
		got, err := ContentHash(tc.value)
		if err != nil || got != tc.want {
			t.Fatalf("%s: %s %v, want %s", name, got, err, tc.want)
		}
	}
}
