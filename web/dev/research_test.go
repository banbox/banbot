package dev

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/workspace/report"
	"gopkg.in/yaml.v3"
)

func TestResearchCoverageGaps(t *testing.T) {
	ranges := []*orm.SRange{
		{Table: "kline_1m", Timeframe: "1m", StartMs: 80, StopMs: 110, HasData: true},
		{Table: "kline_1m", Timeframe: "1m", StartMs: 130, StopMs: 150, HasData: true},
		{Table: "kline_1m", Timeframe: "1m", StartMs: 150, StopMs: 160, HasData: true},
		{Table: "kline_1m", Timeframe: "1m", StartMs: 110, StopMs: 130},
		{Table: "kline_5m", Timeframe: "5m", StartMs: 100, StopMs: 200, HasData: true},
	}
	for _, tc := range []struct {
		table       string
		start, stop int64
		want        [][2]int64
	}{
		{"kline_1m", 100, 200, [][2]int64{{110, 130}, {160, 200}}},
		{"kline_1m", 70, 95, [][2]int64{{70, 80}}},
		{"kline_5m", 100, 200, nil},
		{"kline_1h", 100, 200, [][2]int64{{100, 200}}},
	} {
		if got := coverageGaps(ranges, tc.table, tc.start, tc.stop); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s [%d, %d): got %v want %v", tc.table, tc.start, tc.stop, got, tc.want)
		}
	}
}

func TestResearchBenchmarkClosedBarsOnly(t *testing.T) {
	bar := func(start, end int64, closed bool, close any) *orm.DataSeries {
		return &orm.DataSeries{TimeMS: start, EndMS: end, Closed: closed, Values: map[string]any{"close": close}}
	}
	rows := []*orm.DataSeries{
		bar(90, 110, true, 10.0), bar(110, 120, true, nil), bar(120, 130, true, int64(8)),
		bar(130, 140, true, 10.0), bar(135, 140, true, 16.0), bar(140, 150, false, 16.0),
		bar(150, 170, true, 17.0),
	}
	if got, want := holdBenchmark(rows, 100, 160), [][2]float64{{130, 0}, {140, 25}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v want %v", got, want)
	}
}

func TestResearchFingerprintsAndRuntime(t *testing.T) {
	configHash := report.ConfigFingerprint("c: true\na: [1,2]\n")
	if configHash == nil || configHash != report.ConfigFingerprint("a: [1, 2] # same\nc: true\n") ||
		configHash == report.ConfigFingerprint("a: [1,3]\nc: true\n") {
		t.Fatal("config digest must identify canonical YAML")
	}
	task := &ormu.Task{StartAt: 100, StopAt: 200, Pairs: "BTC/USDT", Periods: "1h"}
	inputs := map[string]any{"configFingerprint": configHash, "timeWindow": []int64{100, 200}}
	if report.InputFingerprint(task, inputs) != nil {
		t.Fatal("old report without source evidence should leave the fingerprint blank")
	}
	inputs["strategyVersion"] = map[string]string{"sourceSnapshot": "sha256:1"}
	first := report.InputFingerprint(task, inputs)
	task.StopAt++
	if first == nil || first == report.InputFingerprint(task, inputs) {
		t.Fatal("the time window must affect the input digest")
	}
	var fields map[string]any
	info := withResearchRuntime(`{"batchId":"grid","Unified":true}`, 1350*time.Millisecond)
	if err := json.Unmarshal([]byte(info), &fields); err != nil || fields["batchId"] != "grid" ||
		fields["Unified"] != true || fields["runDurationMS"] != 1350.0 || fields["binaryVersion"] == "" {
		t.Fatalf("runtime metadata lost task info: %s", info)
	}
}

func TestResearchDataDraftAndTrialReplay(t *testing.T) {
	raw := []byte(`markets: {crypto: {venue: binance, type: spot}, other: {venue: okx}}
venues: {binance: {x: 1}}
timerange: '20240101-20240201'
pairs: [BTC/USDT]
bt_slippage_bps: 3
pairlists: [{name: demo}]
run_policy:
  - name: alpha
    dirt: any
    params: {fast: 1, fixed: 5}
  - name: beta
    engine: factor
`)
	draft, err := makeDataBacktestDraft(raw, &dataDraftArgs{Timeframe: "1h",
		StartMS: 1704067200123, EndMS: 1704068200123}, "ETH/USDT", "crypto")
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]any
	if err := yaml.Unmarshal(draft, &fields); err != nil {
		t.Fatal(err)
	}
	if fields["time_start"] != "2024-01-01T00:00:00.123Z" || fields["timerange"] != nil ||
		fields["pairlists"] != nil || fields["bt_slippage_bps"] != 3 || len(fields["run_policy"].([]any)) != 1 {
		t.Fatalf("unexpected data draft: %s", draft)
	}
	policy := fields["run_policy"].([]any)[0].(map[string]any)
	if !reflect.DeepEqual(policy["pairs"], []any{"ETH/USDT"}) || !reflect.DeepEqual(policy["run_timeframes"], []any{"1h"}) ||
		!reflect.DeepEqual(policy["markets"], []any{"crypto"}) || len(fields["markets"].(map[string]any)) != 2 {
		t.Fatalf("unexpected policy: %#v", policy)
	}
	legacy := opt.WorkbenchTrial{Group: "1 · alpha:s/15m/ETH/USDT|BTC/USDT", StartMS: 1704067200123,
		EndMS: 1704068200123, Params: map[string]float64{"fast": 8}}
	draft, err = makeTrialBacktestDraft(raw, legacy)
	if err != nil || !strings.Contains(string(draft), "dirt: short") || !strings.Contains(string(draft), "fast: 8") ||
		!strings.Contains(string(draft), "fixed: 5") || !strings.Contains(string(draft), "ETH/USDT") {
		t.Fatalf("legacy trial draft: %s, %v", draft, err)
	}
	pairs := []string{"ETH/USDT"}
	legacy.ReplayPolicy, legacy.ReplayPairs = "name: split-alpha\npairs: [ETH/USDT]\nparams: {fixed: 9}", &pairs
	draft, err = makeTrialBacktestDraft(raw, legacy)
	var replay map[string]any
	if err != nil || yaml.Unmarshal(draft, &replay) != nil || !reflect.DeepEqual(replay["pairs"], []any{"ETH/USDT"}) ||
		!strings.Contains(string(draft), "split-alpha") || !strings.Contains(string(draft), "fixed: 9") {
		t.Fatalf("recorded trial draft: %s, %v", draft, err)
	}
}

func TestResearchCoverageGapsOnBarTables(t *testing.T) {
	ranges := []*orm.SRange{
		{Table: "bar_crypto_1m", Timeframe: "1m", StartMs: 100, StopMs: 150, HasData: true},
		{Table: "bar_stock_1m", Timeframe: "1m", StartMs: 150, StopMs: 200, HasData: true},
		{Table: "bar_crypto_5m", Timeframe: "5m", StartMs: 100, StopMs: 200, HasData: true},
	}
	ins := &orm.Instrument{Kind: orm.KindSpot, Symbol: "BTC/USDT"}
	table := ins.BarTable("1m")
	if !orm.IsBarTable(table) {
		t.Fatalf("instrument bar table %q is not a bar table", table)
	}
	got := coverageGaps(ranges, table, 100, 200)
	want := [][2]int64{{150, 200}}
	if table != "bar_crypto_1m" {
		t.Skipf("default family table is %s", table)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("bar table gaps = %v, want %v", got, want)
	}
	if got := coverageGaps(ranges, "kline_1m", 100, 200); !reflect.DeepEqual(got, [][2]int64{{100, 200}}) {
		t.Fatalf("a legacy kline_ table must not match bar ranges: %v", got)
	}
}
