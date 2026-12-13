package orm

import (
	"testing"
)

func TestSeriesRecordRoundTripPreservesArbitraryValues(t *testing.T) {
	info := NewSeriesInfo("funding", "1m", []SeriesField{{Name: "rate", Type: "DOUBLE"}, {Name: "note", Type: "STRING"}})
	target := &Instrument{ID: 17, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	values := map[string]any{"rate": 0.125, "note": nil, "count": int64(3), "payload": map[string]any{"ok": true}}
	event := &DataSeries{Sid: target.ID, TimeMS: 100, EndMS: 200, TimeFrame: info.TimeFrame, Values: values, Ins: target}
	record := SeriesToRecord(event)
	if record == nil || record.Values["count"] != int64(3) || record.Values["note"] != nil {
		t.Fatalf("record lost arbitrary values: %#v", record)
	}
	got := RecordToSeries(info, target, record)
	if got == nil || got.Values["payload"].(map[string]any)["ok"] != true {
		t.Fatalf("series lost arbitrary values: %#v", got)
	}
}

func TestNewSeriesInfoUsesCanonicalTimeframeTable(t *testing.T) {
	info := NewSeriesInfo("funding_rate", "5m", []SeriesField{{Name: "rate", Type: "float"}})
	if info.Binding.Table != "funding_rate_5m" {
		t.Fatalf("expected canonical timeframe table name, got %q", info.Binding.Table)
	}
	if info.Binding.TimeColumn != "ts" || info.Binding.EndColumn != "end_ms" || info.Binding.SIDColumn != "sid" {
		t.Fatalf("unexpected default binding: %+v", info.Binding)
	}
}
