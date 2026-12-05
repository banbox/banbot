package repro

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"testing/fstest"
)

const orderHeader = "sid,symbol,timeframe,direction,entAt,entTag,exitAt,profit,strategy\n"

func tsReport(detail, orders string) fstest.MapFS {
	return fstest.MapFS{"detail.json": {Data: []byte(detail)}, "orders.csv": {Data: []byte(orders)}}
}

func TestCompareCanonicalTimeSeries(t *testing.T) {
	left := tsReport(
		`{"outDir":"/first","createMS":123,"orderNum":2,"tfHits":{"b":2,"a":1},"plots":{"real":[1.2500,9007199254740993],"labels":["t1","t2"]}}`,
		orderHeader+"55,B,1m,long,t2,b,t3,2,algo\n44,A,1m,short,t1,\"a,b\",t2,-0,algo\n")
	right := tsReport(
		`{"tfHits":{"a":1e0,"b":2},"orderNum":2.0,"plots":{"labels":["t1","t2"],"real":[125e-2,9007199254740993.0]},"createMS":456,"outDir":"/second"}`,
		"symbol,sid,timeframe,direction,entAt,entTag,exitAt,profit,strategy\nA,1,1m,short,t1,\"a,b\",t2,0.000,algo\nB,99,1m,long,t2,b,t3,2.00,algo\n")
	result, err := Compare(t.Context(), left, right)
	if err != nil || !result.Equal || result.Version != Version || result.Difference != nil {
		t.Fatalf("compare = %+v, %v", result, err)
	}
	encode := func(fs fstest.MapFS) []byte {
		projection, err := Load(t.Context(), fs)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(projection)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	if l, r := encode(left), encode(right); !bytes.Equal(l, r) {
		t.Fatalf("different projection bytes\n%s\n%s", l, r)
	}
	right["orders.csv"].Data = bytes.Replace(right["orders.csv"].Data, []byte("2.00,algo"), []byte("2.01,algo"), 1)
	result, err = Compare(t.Context(), left, right)
	if err != nil || result.Equal || result.Difference == nil ||
		result.Difference.Path != "/reports/main/orders/1/profit" ||
		result.Difference.Left.JSON != "2" || result.Difference.Right.JSON != "201e-2" {
		t.Fatalf("compare = %+v, difference = %+v, error = %v", result, result.Difference, err)
	}
}

func TestComparePointerAndNull(t *testing.T) {
	left := tsReport(`{"orderNum":0,"plots":{"labels":[],"real":[]},"tfHits":{"z":1,"a~/b":null}}`, orderHeader)
	right := tsReport(`{"orderNum":0,"plots":{"labels":[],"real":[]},"tfHits":{"z":2}}`, orderHeader)
	result, err := Compare(t.Context(), left, right)
	if err != nil || result.Difference == nil || result.Difference.Path != "/reports/main/detail/tfHits/a~0~1b" ||
		result.Difference.Left == nil || result.Difference.Left.JSON != "null" || result.Difference.Right != nil {
		t.Fatalf("compare = %+v, difference = %+v, error = %v", result, result.Difference, err)
	}
}

func TestCompareSeparateAndUnified(t *testing.T) {
	report := tsReport(`{"orderNum":0,"plots":{"labels":[],"real":[]}}`, orderHeader)
	separate := fstest.MapFS{}
	for _, dir := range []string{"policy_2", "policy_1"} {
		for path, file := range report {
			separate[dir+"/"+path] = file
		}
	}
	if result, err := Compare(t.Context(), separate, separate); err != nil || !result.Equal {
		t.Fatalf("compare separate = %+v, %v", result, err)
	}
	run := `{"Version":1,"Status":"complete","Results":[{"Engine":"factor","StrategyID":"a","ManifestID":"`
	result := `","Book":{"NAV":1}}]}`
	left := fstest.MapFS{
		"run.json":     {Data: []byte(run + "left" + result)},
		"events.jsonl": {Data: []byte("{\"Kind\":\"nav\",\"AtMS\":1,\"NAV\":2,\"Cash\":0}\n")},
	}
	right := fstest.MapFS{
		"run/run.json": {Data: []byte(run + "right" + result)},
		"run/events.jsonl": {Data: []byte("{\"Kind\":\"panel\"}\n" +
			"{\"Cash\":-0.0,\"NAV\":2.0,\"AtMS\":1,\"Kind\":\"nav\"}\n")},
	}
	if diff, err := Compare(t.Context(), left, right); err != nil || !diff.Equal {
		t.Fatalf("compare unified = %+v, %v", diff, err)
	}
	right["run/events.jsonl"].Data = bytes.ReplaceAll(right["run/events.jsonl"].Data, []byte("2.0"), []byte("3.0"))
	if diff, err := Compare(t.Context(), left, right); err != nil || diff.Equal || diff.Difference.Path != "/reports/main/events/0/NAV" {
		t.Fatalf("compare unified = %+v, %v", diff, err)
	}
}

func TestRejectInvalidArtifacts(t *testing.T) {
	valid := `{"orderNum":0,"plots":{"labels":[],"real":[]}}`
	cases := []struct {
		fs   fstest.MapFS
		want string
	}{
		{fstest.MapFS{}, "layout"},
		{fstest.MapFS{"detail.json": {Data: []byte(valid)}}, "orders.csv"},
		{tsReport(valid, orderHeader+"0,A,1m,long,t1,t,t2,0,a\n"), "row count"},
		{tsReport(valid, "symbol,symbol,entAt,exitAt,strategy,profit\n"), "invalid column"},
		{tsReport(valid+"{}", orderHeader), "one JSON object"},
		{tsReport(`{"orderNum":0,"plots":{"real":[1],"labels":[]}}`, orderHeader), "aligned"},
		{fstest.MapFS{"run.json": {Data: []byte(`{"Version":1,"Status":"incomplete"}`)}}, "complete"},
		{fstest.MapFS{"policy_2/detail.json": {Data: []byte(valid)}}, "consecutive"},
	}
	for _, tc := range cases {
		_, err := Compare(t.Context(), tc.fs, tc.fs)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("want %q in error, got %v", tc.want, err)
		}
	}
}

func BenchmarkCompare(b *testing.B) {
	var orders strings.Builder
	orders.WriteString(orderHeader)
	for range 2048 {
		orders.WriteString("1,BTC/USDT,1m,long,2024-01-01 00:00:00,enter,2024-01-02 00:00:00,1.05,strategy\n")
	}
	report := tsReport(`{"orderNum":2048,"plots":{"labels":["t1"],"real":[10000.5]}}`, orders.String())
	b.ReportAllocs()
	for b.Loop() {
		result, err := Compare(b.Context(), report, report)
		if err != nil || !result.Equal {
			b.Fatalf("compare = %+v, %v", result, err)
		}
	}
}
