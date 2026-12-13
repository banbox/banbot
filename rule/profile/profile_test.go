package profile

import (
	"strings"
	"testing"

	"github.com/banbox/banbot/rule"
)

func TestEmbeddedProfilesLoad(t *testing.T) {
	r, err := NewResolver()
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(r.Profiles(), ","); got != "bond,cn_future,cn_stock,crypto,forex,hk_stock,us_future,us_stock" {
		t.Fatalf("profiles = %s", got)
	}
	if got := strings.Join(NewCatalog().Profiles(), ","); got != strings.Join(r.Profiles(), ",") {
		t.Fatalf("catalog profiles = %s", got)
	}
}

func TestParseDoc(t *testing.T) {
	doc, err := ParseDoc([]byte("name: p\ntimezone: UTC\ndefault:\n  sizing: {lot: 100}\n  fees: [{name: a, schedule: [{from: 2024-01-02, rate: 0.5}]}]\nrules:\n  - match: {asset: [stock, etf], inverse: true}\n    set: {multiplier: 2}\n"))
	if err != nil {
		t.Fatal(err)
	}
	if doc.Name != "p" || len(doc.Rules) != 1 || len(doc.Rules[0].Match.Asset) != 2 || doc.Rules[0].Match.Inverse == nil {
		t.Fatalf("doc = %+v", doc)
	}
	// A YAML timestamp stays the text the fee schedule parses itself, a number stays a number.
	fee := doc.Default["fees"].([]any)[0].(map[string]any)["schedule"].([]any)[0].(map[string]any)
	if fee["from"] != "2024-01-02" || fee["rate"] != 0.5 {
		t.Fatalf("schedule = %v", fee)
	}
	if doc.Default["sizing"].(map[string]any)["lot"] != 100 {
		t.Fatalf("lot = %#v", doc.Default["sizing"])
	}
}

func TestParseErrors(t *testing.T) {
	for _, c := range []struct{ doc, want string }{
		{"name: p\nbogus: 1", "bogus"},
		{"name: p\ndefault: [1]", "mapping"},
		{"name: p\ndefault: {sizing: {lott: 1}}", "lott"},
		{"default: {}", "without name"},
	} {
		r := rule.NewEmptyResolver()
		if err := Load(r, []byte(c.doc)); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("Load(%q) = %v, want %q", c.doc, err, c.want)
		}
	}
}

func TestParsePatchRoundTrip(t *testing.T) {
	p, err := ParsePatch([]byte("{sizing: {lot: 200}}"))
	if err != nil {
		t.Fatal(err)
	}
	back, err := ParsePatch([]byte(p.String()))
	if err != nil || back.String() != p.String() {
		t.Fatalf("round trip %q -> %v %v", p.String(), back, err)
	}
	if _, err := ParsePatch([]byte("{sizing: {lott: 1}}")); err == nil {
		t.Fatal("unknown key accepted")
	}
	if p, err := ParsePatch(nil); err != nil || p.String() != "" {
		t.Fatalf("empty patch = %v %v", p, err)
	}
}

func TestPatchStringIsFlowYAML(t *testing.T) {
	p, err := ParsePatch([]byte(`{sizing: {lot: 200, odd_lot: "close all"}, fees: [{name: a, rate: 0.5, side: "yes"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	want := `{fees: [{name: a, rate: 0.5, side: "yes"}], sizing: {lot: 200, odd_lot: "close all"}}`
	if got := p.String(); got != want {
		t.Fatalf("String = %s, want %s", got, want)
	}
	if back, err := ParsePatch([]byte(p.String())); err != nil || back.String() != want {
		t.Fatalf("round trip = %v %v", back, err)
	}
}
