package catalog

import (
	"reflect"
	"testing"

	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/exg/rulemap"
	"github.com/banbox/banbot/orm/ormtest"

	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/market/rule/profile"
	"github.com/banbox/banbot/orm"
)

// Every fact of rule.Spec survives persistence: for each asset class, the spec rebuilt from a stored row equals
// rulemap.RuleSpec of the market the row was built from, on both backends, and resolves to the same rules.
func TestInstrumentSpecRoundTripsThroughPersistence(t *testing.T) {
	resolver, err := profile.NewResolver()
	if err != nil {
		t.Fatal(err)
	}
	catalog := NewCatalog()
	for i, fx := range ormtest.InstrumentFixtures() {
		t.Run(fx.Name, func(t *testing.T) {
			want, err := rulemap.RuleSpec(fx.Venue, fx.Market)
			if err != nil {
				t.Fatal(err)
			}
			ins, err := orm.NewInstrument(fx.Venue, fx.Info, fx.Market)
			if err != nil {
				t.Fatal(err)
			}
			if ins.ID != 0 || ins.Ver != 0 {
				t.Fatalf("a new instrument has neither sid nor version: %+v", ins)
			}
			if ins.Scope != fx.Scope || ins.Asset != fx.Asset || ins.Kind != fx.Kind || exgmarket.MarketTypeOf(ins.Kind, ins.Inverse) != fx.Legacy ||
				ins.Inverse != fx.Market.Inverse || ins.IsContract() != fx.Market.Contract {
				t.Fatalf("identity = scope %s asset %s kind %s inverse %v legacy %s", ins.Scope, ins.Asset, ins.Kind, ins.Inverse, exgmarket.MarketTypeOf(ins.Kind, ins.Inverse))
			}
			if ins.Base != fx.Market.Base || ins.Quote != fx.Market.Quote || ins.Settle != fx.Market.Settle {
				t.Fatalf("currencies = %s/%s/%s, want the market's", ins.Base, ins.Quote, ins.Settle)
			}
			if ins.ListMs != fx.Market.Created || ins.Expiry != fx.Market.Expiry || ins.DelistMs != fx.Market.Expiry ||
				ins.Strike != fx.Market.Strike || ins.OptType != fx.Market.OptionType {
				t.Fatalf("listing facts = %+v", ins)
			}
			if ins.CalendarID == "" || ins.TZ == "" {
				t.Fatalf("calendar reference missing: id=%q tz=%q", ins.CalendarID, ins.TZ)
			}
			// the fallback knows only the asset classes with one profile everywhere; a stock or future takes the
			// profile of its market (here the fixture's), whatever currency it is priced in
			wantDefault := defaultRuleProfileAssets[ins.Asset]
			if ins.Asset == "" {
				wantDefault = "crypto"
			}
			if got := DefaultRuleProfile(ins); got != wantDefault || (wantDefault != "" && got != fx.Profile) {
				t.Fatalf("DefaultRuleProfile = %q, want %q (fixture profile %q)", got, wantDefault, fx.Profile)
			}
			ins.ID, ins.Ver = int32(i+1), 1_750_000_000_123_456+int64(i)
			for _, quest := range []bool{false, true} {
				got := ormtest.StoredInstrument(t, ins, quest)
				if !reflect.DeepEqual(got, ins) {
					t.Fatalf("quest=%v: stored row differs\n got  %+v\n want %+v", quest, got, ins)
				}
				spec, err := got.Spec()
				if err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(spec, want) {
					t.Fatalf("quest=%v: spec of the stored row differs from rulemap.RuleSpec\n got  %+v\n want %+v", quest, spec, want)
				}
			}

			// the catalog resolves the stored row to the rules the market itself resolves to
			if err := catalog.CacheChecked(ormtest.StoredInstrument(t, ins, true)); err != nil {
				t.Fatal(err)
			}
			fromMarket, err := resolver.Resolve(fx.Profile, &want)
			if err != nil {
				t.Fatalf("resolve market spec: %v", err)
			}
			catalog.SetRuleProfiles(nil, func(*orm.Instrument) string { return fx.Profile })
			fromCatalog, err := catalog.RuleSet(ins.ID)
			if err != nil {
				t.Fatalf("catalog rule set: %v", err)
			}
			if fromCatalog.Profile() != fromMarket.Profile() || !reflect.DeepEqual(fromCatalog.Spec(), fromMarket.Spec()) {
				t.Fatalf("rule set spec differs: %+v vs %+v", fromCatalog.Spec(), fromMarket.Spec())
			}
			if !reflect.DeepEqual(fromCatalog.Sizing(), fromMarket.Sizing()) || !reflect.DeepEqual(fromCatalog.Margin(), fromMarket.Margin()) ||
				!reflect.DeepEqual(fromCatalog.Tradability(), fromMarket.Tradability()) || !reflect.DeepEqual(fromCatalog.Fees(), fromMarket.Fees()) ||
				fromCatalog.Settlement() != fromMarket.Settlement() || !reflect.DeepEqual(fromCatalog.Position(), fromMarket.Position()) {
				t.Fatalf("resolved rules differ for %s", fx.Name)
			}
			const price, qty = 123.4567, 7.0
			if fromCatalog.Multiplier() != fromMarket.Multiplier() || fromCatalog.Inverse() != fromMarket.Inverse() ||
				fromCatalog.TickAt(price) != fromMarket.TickAt(price) || fromCatalog.Notional(price, qty) != fromMarket.Notional(price, qty) ||
				fromCatalog.InitMargin(rule.Buy, price, qty, 3) != fromMarket.InitMargin(rule.Buy, price, qty, 3) ||
				fromCatalog.MaintMargin(rule.Sell, price, qty) != fromMarket.MaintMargin(rule.Sell, price, qty) ||
				fromCatalog.ShortAllowed() != fromMarket.ShortAllowed() || fromCatalog.SellLockDays() != fromMarket.SellLockDays() {
				t.Fatalf("observable rules differ for %s", fx.Name)
			}
		})
	}
}
