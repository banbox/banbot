package rule

import (
	"reflect"
	"strings"
	"testing"
)

func TestDecodeTreeIsStrict(t *testing.T) {
	for _, c := range []struct {
		name string
		tree Tree
		want string // error substring, "" = ok
	}{
		{"ok", Tree{"sizing": Tree{"lot": 100, "ticks": []any{Tree{"upto": 1.5, "tick": 0.01}}}, "multiplier": 2.0}, ""},
		{"unknown root", Tree{"bogus": 1}, `"bogus"`},
		{"unknown nested", Tree{"sizing": Tree{"lott": 1}}, `sizing: unknown field "lott"`},
		{"unknown in list", Tree{"fees": []any{Tree{"name": "a", "rat": 1}}}, `fees[0]: unknown field "rat"`},
		{"wrong kind", Tree{"sizing": Tree{"lot": "many"}}, "sizing.lot"},
		{"not a mapping", Tree{"sizing": []any{1}}, "sizing"},
		{"fractional int", Tree{"settlement": Tree{"cash_days": 1.5}}, "settlement.cash_days"},
		{"scalar as text", Tree{"fees": []any{Tree{"name": 7}}}, ""},
	} {
		_, err := decodeDef(c.tree)
		if (c.want == "") != (err == nil) || (err != nil && !strings.Contains(err.Error(), c.want)) {
			t.Errorf("%s: err = %v, want %q", c.name, err, c.want)
		}
	}
}

func TestEncodeTreeRoundTrip(t *testing.T) {
	one := 1.0
	in := &ruleDef{
		Multiplier: 10,
		Sizing:     Sizing{Lot: 100, Ticks: []TickBand{{Upto: 5, Tick: 0.01}, {Tick: 0.05}}},
		Fees:       []FeeDef{{Name: "c", Rate: 0.001, Maker: &one, Offsets: []string{"open"}}},
		Tradability: Tradability{
			Sessions: map[string]string{"default": "continuous"},
		},
	}
	tree := encodeTree(reflect.ValueOf(in)).(map[string]any)
	out, err := decodeDef(tree)
	if err != nil {
		t.Fatal(err)
	}
	// An unset slice encodes as an empty one (it replaces a lower layer's), so compare the trees.
	if back := encodeTree(reflect.ValueOf(out)); !reflect.DeepEqual(tree, back) {
		t.Fatalf("round trip:\n in  %v\n out %v", tree, back)
	}
	if out.Fees[0].Maker == nil || *out.Fees[0].Maker != 1 || out.Sizing.Ticks[1].Tick != 0.05 {
		t.Fatalf("decoded %+v", out)
	}
}
