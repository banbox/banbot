package orm

import (
	"reflect"
	"testing"

	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banexg"
)

func barFamilyTestInstrument(sid int32, asset, kind string) *Instrument {
	return &Instrument{ID: sid, Scope: "T", Asset: asset, Kind: kind, Symbol: "S" + asset + kind, Base: "S", Quote: "Q"}
}

var barFamilyTestIns = map[string]*Instrument{
	BarFamilyCrypto: barFamilyTestInstrument(11, banexg.AssetCrypto, KindSpot),
	BarFamilyStock:  barFamilyTestInstrument(12, banexg.AssetStock, KindSpot),
	BarFamilyFuture: barFamilyTestInstrument(13, banexg.AssetFuture, KindFuture),
	BarFamilyFX:     barFamilyTestInstrument(14, banexg.AssetForex, KindSpot),
}

// Every family column declares an aggregation rule the merge and the SQL path implement, a storage type, and
// at most one column per Kline member; the OHLCV core leads every family.
func TestBarFamilyDataIsComplete(t *testing.T) {
	for _, fam := range BarFamilies() {
		members := map[string]string{}
		for i := range fam.Fields {
			field := &fam.Fields[i]
			if field.AggRuleOf == barAggOther {
				t.Errorf("%s.%s: aggregation rule %q is not implemented", fam.Name, field.Name, field.Agg)
			}
			if field.Type != "float" && field.Type != "int" {
				t.Errorf("%s.%s: type %q", fam.Name, field.Name, field.Type)
			}
			if field.Kline != "" {
				if other, dup := members[field.Kline]; dup {
					t.Errorf("%s: Kline member %s feeds both %s and %s", fam.Name, field.Kline, other, field.Name)
				}
				members[field.Kline] = field.Name
			}
			if i < len(OhlcvBarFields) && field.Name != OhlcvBarFields[i].Name {
				t.Errorf("%s: column %d is %s, want the OHLCV core first", fam.Name, i, field.Name)
			}
			if isBarKeyColumn(field.Name) {
				t.Errorf("%s.%s collides with a structural column", fam.Name, field.Name)
			}
		}
		for _, tf := range StoredKlineTimeframes() {
			if _, err := fam.Partition(tf); err != nil {
				t.Errorf("%v", err)
			}
		}
	}
	if !reflect.DeepEqual(BarFamilyByName(BarFamilyCrypto).FieldNames(), DefaultKlineFields()) {
		t.Fatalf("the default kline fields are not the crypto family columns")
	}
}

func TestBarFamilyResolveFields(t *testing.T) {
	stock, crypto, fx := BarFamilyByName(BarFamilyStock), BarFamilyByName(BarFamilyCrypto), BarFamilyByName(BarFamilyFX)
	if got := stock.ResolveFields(nil); !reflect.DeepEqual(got, stock.FieldNames()) {
		t.Fatalf("empty projection = %v", got)
	}
	// The legacy default list resolves to the family's Kline-fed columns; unknown names are extension columns.
	if got, want := stock.ResolveFields(append(DefaultKlineFields(), "limit_up", "my_ext", "quote")),
		[]string{"open", "high", "low", "close", "volume", "amount", "limit_up", "my_ext"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("stock projection = %v, want %v", got, want)
	}
	if got, want := fx.ResolveFields(DefaultKlineFields()), []string{"open", "high", "low", "close", "volume"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("fx projection = %v, want %v", got, want)
	}
	// The default family keeps every name as asked: `amount` there is an extension column.
	if got, want := crypto.ResolveFields([]string{"close", "amount", "close"}), []string{"close", "amount"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("crypto projection = %v, want %v", got, want)
	}
}

func TestBarFamilyWriteValue(t *testing.T) {
	crypto, stock := BarFamilyByName(BarFamilyCrypto), BarFamilyByName(BarFamilyStock)
	empty := map[string]any{}
	if crypto.WriteValue(empty, "quote") != float64(0) || crypto.WriteValue(empty, "buy_volume") != float64(0) || crypto.WriteValue(empty, "trade_num") != int64(0) {
		t.Fatal("missing ZeroFill columns are not written as zero")
	}
	for _, name := range []string{"amount", "pre_close", "limit_up", "limit_down", "close", "my_ext"} {
		if stock.WriteValue(empty, name) != nil {
			t.Fatalf("missing %s is not written as NULL", name)
		}
	}
	// An explicit nil is NULL even for a ZeroFill column; a present value is written as is.
	if crypto.WriteValue(map[string]any{"quote": nil}, "quote") != nil || stock.WriteValue(map[string]any{"amount": 3.5}, "amount") != 3.5 {
		t.Fatal("present values are not written as given")
	}
	// `quote` is not a column of the stock family: missing means NULL there.
	if stock.WriteValue(empty, "quote") != nil {
		t.Fatal("a crypto ZeroFill column leaked into the stock family")
	}
}

// Resampling aggregates every family column by its rule: sums skip NULLs (ZeroFill sums count missing as zero),
// first/last take the first/last known value, and a column without any value in the bucket stays absent/NULL.
func TestResampleAggregatesFamilyColumns(t *testing.T) {
	mk := func(ins *Instrument, i int, extra map[string]any) *DataSeries {
		values := map[string]any{"open": 10.0 + float64(i), "high": 20.0 + float64(i), "low": 5.0 - float64(i), "close": 11.0 + float64(i), "volume": 1.0}
		for k, v := range extra {
			values[k] = v
		}
		return &DataSeries{Source: SeriesSourceKline, Sid: ins.ID, Ins: ins, TimeMS: int64(i) * 60_000, EndMS: int64(i+1) * 60_000, TimeFrame: "1m", Closed: true, Values: values}
	}
	agg := func(ins *Instrument, rows []*DataSeries) map[string]any {
		t.Helper()
		out, done, err := ResampleDataSeries(ins, "5m", rows, nil, 300_000, 0, 60_000, calendar.FullDay, false)
		if err != nil || !done || len(out) != 1 {
			t.Fatalf("resample: %d bars, done=%v, err=%v", len(out), done, err)
		}
		return out[0].Values
	}
	core5 := map[string]any{"open": 10.0, "high": 24.0, "low": 1.0, "close": 15.0, "volume": 5.0}
	with := func(extra map[string]any) map[string]any {
		out := map[string]any{}
		for k, v := range core5 {
			out[k] = v
		}
		for k, v := range extra {
			out[k] = v
		}
		return out
	}

	stock := barFamilyTestIns[BarFamilyStock]
	got := agg(stock, []*DataSeries{
		mk(stock, 0, map[string]any{"amount": nil, "pre_close": nil, "limit_up": 11.0, "limit_down": 9.0}),
		mk(stock, 1, map[string]any{"amount": 100.0, "pre_close": 10.0, "limit_up": 11.0, "limit_down": 9.0}),
		mk(stock, 2, map[string]any{"amount": 50.0, "pre_close": 10.5}),
		mk(stock, 3, map[string]any{"limit_up": 12.0, "limit_down": nil}),
		mk(stock, 4, map[string]any{"amount": nil}),
	})
	if want := with(map[string]any{"amount": 150.0, "pre_close": 10.0, "limit_up": 12.0, "limit_down": 9.0}); !reflect.DeepEqual(got, want) {
		t.Fatalf("stock bucket = %v, want %v", got, want)
	}
	// All sources NULL or missing: the column stays NULL / absent, never zero.
	got = agg(stock, []*DataSeries{mk(stock, 0, map[string]any{"amount": nil}), mk(stock, 1, nil), mk(stock, 2, nil), mk(stock, 3, nil), mk(stock, 4, nil)})
	if val, ok := got["amount"]; !ok || val != nil {
		t.Fatalf("all-NULL amount aggregated to %#v (present %v)", val, ok)
	}
	if _, ok := got["limit_up"]; ok {
		t.Fatalf("a column no source carries appeared: %v", got)
	}

	future := barFamilyTestIns[BarFamilyFuture]
	got = agg(future, []*DataSeries{
		mk(future, 0, map[string]any{"amount": 1.0, "oi": 500.0, "pre_settle": 99.0}),
		mk(future, 1, map[string]any{"amount": 2.0, "oi": 510.0, "pre_settle": 99.0}),
		mk(future, 2, map[string]any{"amount": 3.0, "oi": nil}),
		mk(future, 3, map[string]any{"amount": 4.0, "oi": 530.0, "settle": 101.0}),
		mk(future, 4, map[string]any{"amount": 5.0}),
	})
	if want := with(map[string]any{"amount": 15.0, "oi": 530.0, "settle": 101.0, "pre_settle": 99.0}); !reflect.DeepEqual(got, want) {
		t.Fatalf("future bucket = %v, want %v", got, want)
	}

	fx := barFamilyTestIns[BarFamilyFX]
	if got = agg(fx, []*DataSeries{mk(fx, 0, nil), mk(fx, 1, nil), mk(fx, 2, nil), mk(fx, 3, nil), mk(fx, 4, nil)}); !reflect.DeepEqual(got, core5) {
		t.Fatalf("fx bucket = %v, want %v", got, core5)
	}

	// Crypto regression: quote, buy_volume and trade_num are always present sums (missing counts as zero), with
	// and without an instrument, exactly as the single kline family behaved.
	for _, ins := range []*Instrument{barFamilyTestIns[BarFamilyCrypto], nil} {
		rows := make([]*DataSeries, 5)
		for i := range rows {
			src := barFamilyTestIns[BarFamilyCrypto]
			rows[i] = mk(src, i, map[string]any{"quote": 2.0, "buy_volume": 0.5, "trade_num": int64(3)})
			rows[i].Ins = ins
		}
		delete(rows[2].Values, "quote")
		delete(rows[2].Values, "trade_num")
		if want := with(map[string]any{"quote": 8.0, "buy_volume": 2.5, "trade_num": int64(12)}); !reflect.DeepEqual(agg(ins, rows), want) {
			t.Fatalf("crypto bucket (ins %v) = %v, want %v", ins != nil, agg(ins, rows), want)
		}
		for i := range rows {
			delete(rows[i].Values, "quote")
			delete(rows[i].Values, "buy_volume")
			delete(rows[i].Values, "trade_num")
		}
		if want := with(map[string]any{"quote": 0.0, "buy_volume": 0.0, "trade_num": int64(0)}); !reflect.DeepEqual(agg(ins, rows), want) {
			t.Fatalf("crypto bucket without the optional columns = %v, want %v", agg(ins, rows), want)
		}
	}
	// A column of another family on a crypto row is an extension column there: aggregated by the family data
	// of that name (amount = sum), and Instrument.AggRules / RegisterFieldAggRule still take precedence.
	crypto := barFamilyTestIns[BarFamilyCrypto]
	rows := make([]*DataSeries, 5)
	for i := range rows {
		rows[i] = mk(crypto, i, map[string]any{"amount": 2.0, "oi": float64(i)})
	}
	got = agg(crypto, rows)
	if got["amount"] != 10.0 || got["oi"] != 4.0 {
		t.Fatalf("foreign family columns on a crypto bucket = amount %v oi %v", got["amount"], got["oi"])
	}
	info := NewSeriesInfo(SeriesSourceKline, "1m", nil)
	overridden := *stock
	overridden.AggRules = `{"amount":"last"}`
	for field, want := range map[string]string{"amount": "sum", "pre_close": "first", "limit_up": "last", "settle": "last", "open": "first", "high": "max", "low": "min", "trade_num": "sum", "unknown_ext": "last"} {
		if got := seriesAggRule(info, stock, field); got != want {
			t.Errorf("rule of %s = %s, want %s", field, got, want)
		}
	}
	if got := seriesAggRule(info, &overridden, "amount"); got != "last" {
		t.Fatalf("Instrument.AggRules did not override the family rule: %s", got)
	}
	if got := seriesAggRule(NewSeriesInfo("custom_src", "1m", nil), stock, "amount"); got != "last" {
		t.Fatalf("family rules leaked into a non-OHLC source: %s", got)
	}
}
