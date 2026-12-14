package orders

import (
	"testing"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/testkit"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/market/rule/profile"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/rtenv"
)

// The embedded execution account (live, dry-run) receives the ex-date events of the data layer through the same
// strategy-state observer as the back-test ledger and the same translation (CorpActionsOf): a dividend with its
// pay time, a split, and, for a vendor factor without corporate actions, the implied cash and split.
func TestTSOrderMgrObservesExDateEvents(t *testing.T) {
	resolver, err := profile.NewResolver()
	if err != nil {
		t.Fatal(err)
	}
	rs, err := resolver.Resolve("cn_stock", &rule.Spec{Symbol: "600000", Asset: "stock", Kind: rule.KindSpot, Quote: "CNY", Settle: "CNY"})
	if err != nil {
		t.Fatal(err)
	}
	inst, err := ledger.NewInstrument(ledger.InstrumentSpec{ID: "sh", Rules: rs, MoneyScale: 2, Calendar: "XSHG"})
	if err != nil {
		t.Fatal(err)
	}
	cal, err := calendar.NewFromTemplates(calendar.TemplateSpec{TZ: "Asia/Shanghai", From: 20240101, To: 20241231, Sessions: []calendar.Template{
		{Kind: calendar.KindRegular, Start: 9*60 + 30, End: 11*60 + 30}, {Kind: calendar.KindRegular, Start: 13 * 60, End: 15 * 60}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	var applied []ledger.BookEvent
	host := testkit.NewSettleHost([]testkit.BanexgInstrument{{Symbol: "600000", Instrument: inst}},
		func(string) (*calendar.Calendar, bool) { return cal, true }, nil, func(ev ledger.BookEvent) error {
			applied = append(applied, ev)
			return ledger.ErrNotApplicable
		})
	symbols := catalog.NewCatalogForVenue("v")
	ins := &orm.Instrument{ID: 7, Scope: "v", Symbol: "600000", Kind: orm.KindSpot}
	if err := symbols.SetInstruments([]*orm.Instrument{ins}); err != nil {
		t.Fatal(err)
	}
	m := &TSOrderMgr{Deps: &biz.RuntimeDeps{
		Env:        &rtenv.Env{Symbols: symbols},
		Strategies: engine.NewState()}}
	m.settleOnce.Do(func() {})
	m.settle = host
	m.Deps.Strategies.AddAdjEventSub(m.ObserveAdjEvent)

	const ex, pay = int64(1_709_856_000_000), int64(1_710_115_200_000) // 2024-03-08, 2024-03-11 (UTC midnight)
	if err := host.ObserveBar(t.Context(), "600000", ex-3_600_000, map[string]any{"close": 11.0}); err != nil {
		t.Fatal(err)
	}
	m.Deps.Strategies.ApplyAdjEvent(&orm.AdjEvent{Sid: 7, TimeMS: ex, Kind: orm.AdjEventCorpAction, PriceRatio: 0.5, ShareRatio: 2, LevelRatio: 0.5,
		Actions: []*orm.CorpAction{{Sid: 7, ExMS: ex, Type: "dividend", Cash: 0.5, PayMS: pay}, {Sid: 7, ExMS: ex, Type: "split", Ratio: 2}}})
	// a roll is not a corporate action
	m.Deps.Strategies.ApplyAdjEvent(&orm.AdjEvent{Sid: 7, TimeMS: ex, Kind: orm.AdjEventRoll, PriceRatio: 0.9, ShareRatio: 1, LevelRatio: 0.9})
	if err := host.Tick(pay + 86_400_000); err != nil {
		t.Fatal(err)
	}
	got := map[ledger.EventKind]int{}
	for _, ev := range applied {
		got[ev.Kind]++
	}
	if got[ledger.EventDividend] != 1 || got[ledger.EventDividendPay] != 1 || got[ledger.EventSplit] != 1 {
		t.Fatalf("events at the account = %v, want one dividend, one pay, one split", got)
	}
	// only a factor: the cash and the split the factor implies from the last close 11.00: 11 x (1 - 0.45 x 2) = 1.10
	acts := account.CorpActionsOf("sh", &orm.AdjEvent{Kind: orm.AdjEventCorpAction, TimeMS: ex, PriceRatio: 0.45, ShareRatio: 2}, 11)
	if len(acts) != 2 || acts[0].Type != ledger.CorpDividend || acts[1].Type != ledger.CorpSplit || acts[1].Ratio != 2 {
		t.Fatalf("implied actions = %+v", acts)
	}
	if d := acts[0].Cash - 1.1; d > 1e-9 || d < -1e-9 {
		t.Fatalf("implied cash = %v, want 1.1", acts[0].Cash)
	}
	if account.CorpActionsOf("sh", &orm.AdjEvent{Kind: orm.AdjEventRoll}, 11) != nil {
		t.Fatal("a roll produced corporate actions")
	}
}
