package trader

import (
	"github.com/banbox/banbot/strat/engine"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
)

func scnAShareWithRules(t *testing.T, rules *config.MarketRules) *scnEnv {
	cal := scnTemplateCalendar(t, "Asia/Shanghai",
		calendar.Template{Kind: calendar.KindRegular, Start: 9*60 + 30, End: 11*60 + 30},
		calendar.Template{Kind: calendar.KindRegular, Start: 13 * 60, End: 15 * 60})
	return newScenario(t, scnSetup{
		Instruments: []*orm.Instrument{{Symbol: "600000", Asset: banexg.AssetStock, Kind: orm.KindSpot, Base: "600000", Quote: "CNY", Settle: "CNY",
			Multiplier: 1, Tick: 0.01, Lot: 100, CalendarID: "XSHG", TZ: "Asia/Shanghai", Rules: orm.InsRules{QtyStep: 1}}},
		Calendars: map[string]*calendar.Calendar{"XSHG": cal},
		TZ:        "Asia/Shanghai", TF: "1h", Base: "CNY", Wallet: map[string]float64{"CNY": 100_000},
		Rules: rules,
	})
}

func scnBoughtQty(t *testing.T, env *scnEnv) float64 {
	t.Helper()
	env.feedWith(scnBar{At: "2024-03-04 10:00", C: 10}, func(s *strat.StratJob) {
		if err := engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "buy", LegalCost: 10_550}); err != nil {
			t.Fatalf("open: %v", err.Short())
		}
	})
	env.feed(scnBar{At: "2024-03-04 13:00", C: 10})
	return env.Ledger().Exposure(1).Long
}

// A market's `rules` override changes what a back-test does: the class patch changes the lot the buy is
// rounded to, the symbol patch wins over the class patch, and without rules the profile lot (100) applies.
func TestScenarioMarketRulesOverrideLot(t *testing.T) {
	// a stake of CNY 10,550 at 10.00 is 1055 shares
	if got := scnBoughtQty(t, scnAShareWithRules(t, nil)); got != 1000 {
		t.Fatalf("profile lot: bought %v, want 1000", got)
	}
	class := map[string]interface{}{"sizing": map[string]interface{}{"lot": 300, "qty_step": 1}}
	if got := scnBoughtQty(t, scnAShareWithRules(t, &config.MarketRules{Class: class})); got != 900 {
		t.Fatalf("class lot 300: bought %v, want 900", got)
	}
	own := map[string]map[string]interface{}{"600000": {"sizing": map[string]interface{}{"lot": 500, "qty_step": 1}}}
	if got := scnBoughtQty(t, scnAShareWithRules(t, &config.MarketRules{Class: class, Symbols: own})); got != 1000 {
		t.Fatalf("symbol lot 500 over class 300: bought %v, want 1000", got)
	}
	own = map[string]map[string]interface{}{"600000": {"sizing": map[string]interface{}{"lot": 400, "qty_step": 1}}}
	if got := scnBoughtQty(t, scnAShareWithRules(t, &config.MarketRules{Class: class, Symbols: own})); got != 800 {
		t.Fatalf("symbol lot 400 over class 300: bought %v, want 800", got)
	}
}
