package rule_test

import (
	"testing"

	. "github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/market/rule/profile"
)

func TestMergePatchesLayersLaterWins(t *testing.T) {
	parse := func(text string) *Patch {
		p, err := profile.ParsePatch([]byte(text))
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	if MergePatches(nil, nil) != nil || (*Patch)(nil).String() != "" {
		t.Fatal("empty merge is not nil")
	}
	merged := MergePatches(parse("{sizing: {lot: 200, qty_step: 1}}"), nil, parse("{sizing: {lot: 50}, tradability: {short_allowed: true}}"))
	back := parse(merged.String()) // String is what ParsePatch reads back
	if merged.String() != back.String() {
		t.Fatalf("round trip: %q != %q", merged.String(), back.String())
	}
	resolver, err := profile.NewResolver()
	if err != nil {
		t.Fatal(err)
	}
	rs, err := resolver.Resolve("cn_stock", &Spec{Symbol: "600000", Scope: "XSHG", Asset: "stock", Kind: KindSpot, Quote: "CNY", Settle: "CNY", Lot: 100, Override: back})
	if err != nil {
		t.Fatal(err)
	}
	if rs.Sizing().Lot != 50 || rs.Sizing().QtyStep != 1 || !rs.Tradability().ShortAllowed {
		t.Fatalf("sizing=%+v tradability=%+v", rs.Sizing(), rs.Tradability())
	}
}
