package live

import (
	"reflect"
	"strings"
	"testing"

	"github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/series"
)

func TestNormalizeDataSubValidatesAndProjectsSeriesFields(t *testing.T) {
	info := orm.NewSeriesInfo("custom_metric", "1h", []orm.SeriesField{
		{Name: "value", Type: "float"}, {Name: "count", Type: "int"},
	})
	sub := &series.DataSub{
		Ins: &orm.Instrument{Symbol: "BTCUSDT"}, Fields: []string{"value"}, SeriesFields: []string{"count"},
	}
	got, err := source.NormalizeDataSub(info, sub)
	if err != nil {
		t.Fatalf("NormalizeDataSub failed: %v", err)
	}
	if !reflect.DeepEqual(got.Fields, []string{"value", "count"}) || !reflect.DeepEqual(got.SeriesFields, []string{"count"}) {
		t.Fatalf("series fields should be included in the query projection: %+v", got)
	}
	sub.SeriesFields = []string{"missing"}
	if _, err = source.NormalizeDataSub(info, sub); err == nil || !strings.Contains(err.Error(), `unsupported series field "missing"`) {
		t.Fatalf("expected invalid series field error, got %v", err)
	}
}
