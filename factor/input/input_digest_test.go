package finput

import (
	"bytes"
	"testing"

	fstore "github.com/banbox/banbot/factor/store"
	"github.com/banbox/banbot/orm"
)

// The asynchronous digester must fold exactly the digest the synchronous one does
// (which is the plain sha256 over the per-record ContentHash hex strings).
func TestInputDigesterAsyncMatchesSync(t *testing.T) {
	var batches [][]fstore.VersionRecord
	for b := 0; b < 200; b++ {
		var rows []fstore.VersionRecord
		for sid := int32(1); sid <= 5; sid++ {
			rows = append(rows, fstore.VersionRecord{Series: orm.DataSeries{Source: "kline", Sid: sid, TimeMS: int64(b) * 60000, EndMS: int64(b+1) * 60000, TimeFrame: "1m", Closed: true,
				Values: map[string]any{"close": float64(b) + 0.1*float64(sid), "volume": nil, "n": int64(b)}}, EventTime: int64(b+1) * 60000, Revision: 1, SourceVersion: "v"})
		}
		batches = append(batches, rows)
	}
	run := func(async bool) []byte {
		d := NewInputDigester(async)
		for _, rows := range batches {
			if err := d.Add(rows); err != nil {
				t.Fatal(err)
			}
		}
		sum, err := d.Finish()
		if err != nil {
			t.Fatal(err)
		}
		return sum
	}
	want, got := run(false), run(true)
	if len(want) != 32 || !bytes.Equal(want, got) {
		t.Fatalf("async digest %x differs from sync %x", got, want)
	}
}
