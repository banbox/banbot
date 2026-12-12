package data

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/web/base"
)

func TestPaginatePreservesCustomValuesAndNull(t *testing.T) {
	result := &base.SeriesResult{Data: []*orm.DataSeries{
		{TimeMS: 1, Values: map[string]any{"excluded": true}},
		{TimeMS: 2, Values: map[string]any{"large": int64(9007199254740993), "flag": true, "label": "funding", "nullable": nil}},
		{TimeMS: 3, Values: map[string]any{"next": true}},
	}}
	next := paginate(result, 1, 1)
	if next != 2 {
		t.Fatalf("next cursor = %d, want 2", next)
	}
	raw, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"large":9007199254740993`, `"flag":true`, `"label":"funding"`, `"nullable":null`} {
		if !strings.Contains(string(raw), want) {
			t.Fatalf("serialized response missing %s: %s", want, raw)
		}
	}
	if strings.Contains(string(raw), "excluded") || strings.Contains(string(raw), `"next":`) {
		t.Fatalf("wrong page: %s", raw)
	}
}

func TestPaginateLastPageHasNoCursor(t *testing.T) {
	result := &base.SeriesResult{Data: []*orm.DataSeries{{TimeMS: 5}}}
	if next := paginate(result, 5, 10); next != 0 || len(result.Data) != 0 || result.Data == nil {
		t.Fatalf("next=%d rows=%v", next, result.Data)
	}
}

func TestValidateQueryWindow(t *testing.T) {
	ok := QueryArgs{SID: 1, StartMS: 10, EndMS: 20}
	if err := ValidateQuery(ok); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []QueryArgs{{SID: 0, StartMS: 10, EndMS: 20}, {SID: 1, StartMS: 20, EndMS: 10},
		{SID: 1, StartMS: 10, EndMS: 20, AfterMS: 20}, {SID: 1, StartMS: 10, EndMS: 20, AfterMS: 5}} {
		if ValidateQuery(bad) == nil {
			t.Fatalf("accepted %+v", bad)
		}
	}
}
