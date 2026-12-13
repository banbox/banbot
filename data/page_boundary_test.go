package data

import (
	"math"
	"testing"

	"github.com/banbox/banbot/orm"
)

func TestKlineLoaderReleasesExhaustedPageAtEndBoundary(t *testing.T) {
	row := &orm.DataSeries{TimeMS: 0, EndMS: 60_000, Values: map[string]any{"custom": "wide"}}
	for _, limits := range []struct {
		rows  int
		bytes int64
	}{{1, 0}, {0, 1000}, {0, 0}} {
		loader := &TfSeriesLoader{BatchRows: limits.rows, BatchBytes: limits.bytes, EndMS: 60_000, Caches: []*orm.DataSeries{row}, NextMS: 60_000}
		loader.SetNext()
		if loader.Caches != nil || loader.GetRow() != nil || loader.NextMS != math.MaxInt64 || loader.OffsetMS != 60_000 {
			t.Fatalf("finished loader retained page or lost resume cursor: %+v", loader)
		}
		if row.Values["custom"] != "wide" {
			t.Fatal("releasing page changed previously emitted record")
		}
	}
}
