package hosts

import (
	"slices"
	"testing"

	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/script"
)

func TestScriptPairPicker(t *testing.T) {
	prog, err := script.Compile("pick", `const meta={name:'pick',slot:'filter'};
function filter(ctx){ return ctx.pairs.filter(p=>p.profitSum>0).map(p=>({symbol:p.symbol, score:p.profitSum})); }`, script.SlotFilter)
	if err != nil {
		t.Fatal(err)
	}
	unregister := RegisterScriptPairPicker("pick", func(string) (*script.Program, bool) { return prog, true }, nil)
	defer unregister()
	pick, ok := opt.GetPairPicker(PairPickerPrefix + "pick")
	if !ok {
		t.Fatal("picker not registered")
	}
	res := &opt.BTResult{PairGrps: []*opt.RowItem{
		{Title: "A/USDT", RowPart: opt.RowPart{ProfitSum: 1}},
		{Title: "B/USDT", RowPart: opt.RowPart{ProfitSum: -1}},
		{Title: "C/USDT", RowPart: opt.RowPart{ProfitSum: 5}},
	}}
	if got := pick(res); !slices.Equal(got, []string{"C/USDT", "A/USDT"}) {
		t.Fatalf("got %v", got)
	}
	// A missing script selects nothing instead of everything.
	unregister()
	missing := RegisterScriptPairPicker("pick", func(string) (*script.Program, bool) { return nil, false }, nil)
	defer missing()
	pick, _ = opt.GetPairPicker(PairPickerPrefix + "pick")
	if got := pick(res); len(got) != 0 {
		t.Fatalf("got %v", got)
	}
}
