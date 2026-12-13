package store

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
)

// populate sets every exported, JSON-visible field of v to a non-zero value, recursively. A field added to a
// stored type without the codec learning it makes the round trip below lose it and fail the test.
func populate(v reflect.Value, name string, depth int) {
	switch {
	case v.Type() == reflect.TypeOf(dnum.Dec{}):
		v.Set(reflect.ValueOf(dnum.RequireFromString("12.345")))
		return
	}
	switch v.Kind() {
	case reflect.String:
		v.SetString("s-" + name)
	case reflect.Bool:
		v.SetBool(true)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		v.SetInt(7)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		v.SetUint(3)
	case reflect.Float32, reflect.Float64:
		v.SetFloat(1.5)
	case reflect.Pointer:
		if depth > 6 {
			return
		}
		v.Set(reflect.New(v.Type().Elem()))
		populate(v.Elem(), name, depth+1)
	case reflect.Slice:
		if depth > 6 {
			return
		}
		v.Set(reflect.MakeSlice(v.Type(), 2, 2))
		for i := 0; i < 2; i++ {
			populate(v.Index(i), name, depth+1)
		}
	case reflect.Map:
		if depth > 6 {
			return
		}
		v.Set(reflect.MakeMap(v.Type()))
		key, elem := reflect.New(v.Type().Key()).Elem(), reflect.New(v.Type().Elem()).Elem()
		populate(key, name+"k", depth+1)
		populate(elem, name, depth+1)
		v.SetMapIndex(key, elem)
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			f := v.Type().Field(i)
			if !f.IsExported() || f.Tag.Get("json") == "-" {
				continue
			}
			populate(v.Field(i), f.Name, depth+1)
		}
	}
}

func TestOrderIntentCodecRoundTripsEveryStoredField(t *testing.T) {
	var order ledger.OrderIntent
	populate(reflect.ValueOf(&order).Elem(), "order", 0)
	order.SubmitAtMS = 0
	body, err := encodeOrderIntent(order)
	if err != nil {
		t.Fatal(err)
	}
	if !isBinaryPayload(body) {
		t.Fatal("not binary")
	}
	got, err := decodeOrderIntent(body)
	if err != nil {
		t.Fatal(err)
	}
	want, _ := json.Marshal(order)
	have, _ := json.Marshal(got)
	if string(want) != string(have) {
		t.Fatalf("a stored OrderIntent field is lost by the compact codec:\nwant %s\nhave %s", want, have)
	}
	// the legacy JSON form decodes to the same value and compares equal to the compact one
	legacy, _ := ledger.Payload(order)
	if !sameOrderDefinition(legacy, body) || !sameOrderDefinition(body, legacy) {
		t.Fatal("legacy JSON definition differs from its compact re-encoding")
	}
	order.Steps++
	other, _ := encodeOrderIntent(order)
	if sameOrderDefinition(legacy, other) || sameOrderDefinition(body, other) {
		t.Fatal("different definitions compared equal")
	}
}

func TestFillReportCodecRoundTripsEveryStoredField(t *testing.T) {
	var fill ledger.FillReport
	populate(reflect.ValueOf(&fill).Elem(), "fill", 0)
	body := encodeFillReport(fill)
	got, err := decodeFillReport(body)
	if err != nil {
		t.Fatal(err)
	}
	want, _ := json.Marshal(fill)
	have, _ := json.Marshal(got)
	if string(want) != string(have) {
		t.Fatalf("a stored FillReport field is lost by the compact codec:\nwant %s\nhave %s", want, have)
	}
	out, err := EventJSON("ExchangeFill", []byte(body))
	if err != nil || string(out) != string(want) {
		t.Fatalf("EventJSON %s %v", out, err)
	}
	legacy, _ := ledger.Payload(fill)
	if !sameEventPayload("ExchangeFill", legacy, body) || !sameEventPayload("ExchangeFill", body, legacy) {
		t.Fatal("legacy fill payload differs from its compact re-encoding")
	}
	fill.Steps++
	if sameEventPayload("ExchangeFill", legacy, encodeFillReport(fill)) {
		t.Fatal("different fills compared equal")
	}
	if passthrough, err := EventJSON("Other", []byte(`{"a":1}`)); err != nil || string(passthrough) != `{"a":1}` {
		t.Fatal(passthrough, err)
	}
}

func TestCodecRejectsTruncatedAndTrailingBytes(t *testing.T) {
	var order ledger.OrderIntent
	populate(reflect.ValueOf(&order).Elem(), "order", 0)
	body, _ := encodeOrderIntent(order)
	for n := 2; n < len(body); n += 7 {
		if _, err := decodeOrderIntent(body[:n]); err == nil {
			t.Fatalf("truncated at %d accepted", n)
		}
	}
	if _, err := decodeOrderIntent(body + "x"); err == nil {
		t.Fatal("trailing byte accepted")
	}
	if _, err := decodeFillReport(strings.Replace(body, "O", "F", 1)); err == nil {
		t.Fatal("wrong tag accepted")
	}
}
