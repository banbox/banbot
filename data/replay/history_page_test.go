package replay

import (
	"math"
	"strings"
	"testing"

	"github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/orm"
)

func TestHistSeriesFeederByteBudgetReturnsReadError(t *testing.T) {
	info := orm.NewSeriesInfo("budget_feeder", "event", []orm.SeriesField{{Name: "value", Type: "string"}})
	repo := &stubSeriesRepo{queryRows: []*orm.DataRecord{{Sid: 7, TimeMS: 10, EndMS: 11, Values: map[string]any{"value": strings.Repeat("x", 10000)}}}}
	called := false
	feeder, err := NewHistSeriesFeeder(histSeriesTestDeps(), repo, info, &source.Subscription{Ins: &orm.Instrument{ID: 7}}, func(*orm.DataSeries) { called = true }, 1)
	if err != nil {
		t.Fatal(err)
	}
	feeder.BatchBytes = 1000
	feeder.SetEndMS(40)
	feeder.SetSeek(10)
	if feeder.GetNextMS() == math.MaxInt64 || feeder.RunBatch(feeder.GetBatch()) == nil || called || len(feeder.rows) != 0 {
		t.Fatal("oversized page became silent EOF or callback")
	}
	feeder.BatchBytes = 0
	feeder.SetSeek(10)
	if err := feeder.RunBatch(feeder.GetBatch()); err != nil || !called {
		t.Fatal("reset/disabled budget did not restore legacy behavior", err)
	}
}
