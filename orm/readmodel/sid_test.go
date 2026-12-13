package readmodel

import (
	"reflect"
	"testing"
)

func TestCompareSIDs(t *testing.T) {
	have := []SIDEntry{{"XSHG", "600519.SH", 1}, {"XSHG", "510300.SH", 2}, {"binance", "BTC/USDT", 3}, {"binance", "ETH/USDT", 4}}
	cases := []struct {
		name string
		want []SIDEntry
		res  SIDVerification
	}{
		{"all match", []SIDEntry{{"XSHG", "600519.SH", 1}, {"binance", "BTC/USDT", 3}},
			SIDVerification{OK: true, Checked: 2, Matched: 2, Extra: 2}},
		{"conflict", []SIDEntry{{"XSHG", "600519.SH", 9}},
			SIDVerification{Checked: 1, Extra: 1, Conflicts: []SIDConflict{{"XSHG", "600519.SH", 9, 1}}}},
		{"missing and taken", []SIDEntry{{"XSHG", "000001.SZ", 3}, {"XSHG", "000002.SZ", 77}},
			SIDVerification{Checked: 2, Extra: 2, Missing: []SIDEntry{{"XSHG", "000001.SZ", 3}, {"XSHG", "000002.SZ", 77}},
				Taken: []SIDTaken{{"XSHG", "000001.SZ", 3, "binance", "BTC/USDT"}}}},
	}
	for _, c := range cases {
		got := CompareSIDs(c.want, have)
		want := c.res
		want.SchemaVersion = SchemaVersion
		if want.Conflicts == nil {
			want.Conflicts = []SIDConflict{}
		}
		if want.Missing == nil {
			want.Missing = []SIDEntry{}
		}
		if want.Taken == nil {
			want.Taken = []SIDTaken{}
		}
		if !reflect.DeepEqual(*got, want) {
			t.Errorf("%s:\n got  %+v\n want %+v", c.name, *got, want)
		}
	}
}

func TestCursorRoundTrip(t *testing.T) {
	if n, err := parseCursor("v1.42"); err != nil || n != 42 {
		t.Fatalf("parseCursor = %d %v", n, err)
	}
	for _, bad := range []string{"42", "v2.1", "v1.x", "v1.-3"} {
		if _, err := parseCursor(bad); err == nil {
			t.Errorf("cursor %q was accepted", bad)
		}
		if _, err := parseOffset(bad); err == nil {
			t.Errorf("offset cursor %q was accepted", bad)
		}
	}
}
