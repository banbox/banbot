package ormo

import (
	"reflect"
	"strings"
	"testing"
)

func TestIorderQueryPlan(t *testing.T) {
	cases := []struct {
		name      string
		args      GetOrdersArgs
		wantParts []string
		params    []interface{}
	}{
		{name: "no filter", args: GetOrdersArgs{}, wantParts: []string{" from iorder where 1=1 "}},
		{name: "task and strategy keep their order", args: GetOrdersArgs{TaskID: 3, Strategy: "s1"},
			wantParts: []string{"and task_id=$1 ", "and strategy=$2 "}, params: []interface{}{int64(3), "s1"}},
		{name: "after id pages forward", args: GetOrdersArgs{AfterID: 10, OrderBy: "x"},
			wantParts: []string{" and id > $1 ", "id asc"}, params: []interface{}{10}},
		{name: "negative after id pages backward", args: GetOrdersArgs{AfterID: -10},
			wantParts: []string{" and id < $1 ", "id desc"}, params: []interface{}{10}},
		{name: "open and history status", args: GetOrdersArgs{Status: 1}, wantParts: []string{"and status<$1 "},
			params: []interface{}{InOutStatusFullExit}},
		{name: "history status", args: GetOrdersArgs{Status: 2}, wantParts: []string{"and status=$1 "},
			params: []interface{}{InOutStatusFullExit}},
		{name: "one pair", args: GetOrdersArgs{Pairs: []string{"A/B"}}, wantParts: []string{"and symbol=$1 "}, params: []interface{}{"A/B"}},
		{name: "several pairs and sids", args: GetOrdersArgs{Pairs: []string{"A", "B"}, Sids: []int32{5, 6}},
			wantParts: []string{"and symbol in($1,$2) ", "and sid in($3,$4) "}, params: []interface{}{"A", "B", int64(5), int64(6)}},
		{name: "timeframe", args: GetOrdersArgs{TimeFrame: "1h"}, wantParts: []string{"and timeframe=$1 "}, params: []interface{}{"1h"}},
	}
	for _, c := range cases {
		sqlText, params := iorderQuery(c.args)
		for _, part := range c.wantParts {
			if !strings.Contains(sqlText, part) {
				t.Fatalf("%s: %q lacks %q", c.name, sqlText, part)
			}
		}
		if len(c.params) == 0 && len(params) == 0 {
			continue
		}
		if !reflect.DeepEqual(params, c.params) {
			t.Fatalf("%s: params %#v, want %#v", c.name, params, c.params)
		}
	}
}

func TestExorderQueryPlan(t *testing.T) {
	sqlText, params := exorderQuery(GetOrdersArgs{TaskID: 4, MaxRows: 10}, []int64{7, 8})
	if !strings.HasSuffix(sqlText, "and task_id=$1 and inout_id in ($2,$3) limit $4") {
		t.Fatalf("sql %q", sqlText)
	}
	if want := []interface{}{int64(4), int64(7), int64(8), 21}; !reflect.DeepEqual(params, want) {
		t.Fatalf("params %#v, want %#v", params, want)
	}
	sqlText, params = exorderQuery(GetOrdersArgs{}, []int64{1})
	if !strings.HasSuffix(sqlText, "and inout_id in ($1)") || len(params) != 1 {
		t.Fatalf("unbounded sql %q %v", sqlText, params)
	}
}
