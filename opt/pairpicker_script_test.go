package opt

import (
	"context"
	"slices"
	"testing"

	"github.com/banbox/banbot/opt/report"
	"github.com/banbox/banbot/script"
)

func TestScriptPairPicker(t *testing.T) {
	prog, err := script.Compile("pick", `const meta={name:'pick',slot:'filter'};
function filter(ctx){ return ctx.pairs.filter(p=>p.profitSum>0).map(p=>({symbol:p.symbol, score:p.profitSum})); }`, script.SlotFilter)
	if err != nil {
		t.Fatal(err)
	}
	unregister, err := RegisterScriptPairPicker("pick", func(string) (*script.Program, bool) { return prog, true }, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer unregister()
	if _, err := RegisterScriptPairPicker("pick", func(string) (*script.Program, bool) { return prog, true }, nil); err == nil {
		t.Fatal("duplicate picker registered")
	}
	pick, ok := GetPairPicker(PairPickerPrefix + "pick")
	if !ok {
		t.Fatal("picker not registered")
	}
	res := &BTResult{PairGrps: []*report.RowItem{
		{Title: "A/USDT", RowPart: report.RowPart{ProfitSum: 1}},
		{Title: "B/USDT", RowPart: report.RowPart{ProfitSum: -1}},
		{Title: "C/USDT", RowPart: report.RowPart{ProfitSum: 5}},
	}}
	if got := pick(context.Background(), res); !slices.Equal(got, []string{"C/USDT", "A/USDT"}) {
		t.Fatalf("got %v", got)
	}
	// A missing script selects nothing instead of everything.
	unregister()
	missing, err := RegisterScriptPairPicker("pick", func(string) (*script.Program, bool) { return nil, false }, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer missing()
	pick, _ = GetPairPicker(PairPickerPrefix + "pick")
	if got := pick(context.Background(), res); len(got) != 0 {
		t.Fatalf("got %v", got)
	}
}
