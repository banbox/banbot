package goods

import (
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/refdata"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

const refDay = int64(86_400_000)

// refCatalog is a storage-less catalog of one venue with the given symbols at the given sids.
func refCatalog(t *testing.T, sids map[string]int32) *ormCatalog.Catalog {
	t.Helper()
	catalog := ormCatalog.NewCatalogForVenue("univ")
	for symbol, sid := range sids {
		if err := catalog.CacheChecked(&orm.Instrument{ID: sid, Scope: "univ", Symbol: symbol, Asset: banexg.AssetStock,
			Kind: orm.KindSpot, Quote: "CNY", Settle: "CNY"}); err != nil {
			t.Fatal(err)
		}
	}
	return catalog
}

// refDeps are back-test dependencies whose reference data is pinned in memory.
func refDeps(catalog *ormCatalog.Catalog, refs *RefData) *RuntimeDeps {
	return &RuntimeDeps{
		Env:  &rtenv.Env{Core: core.NewStateWith(core.WithMode(core.ModeBacktest)), Symbols: catalog, Config: config.WrapSnapshot(&config.Config{}, "")},
		Refs: refs}
}

func newTestFilter[T IFilter](t *testing.T, name string, items map[string]interface{}) T {
	t.Helper()
	flt, err := CreateFilter(&config.CommonPairFilter{Name: name, Items: items}, true)
	if err != nil {
		t.Fatalf("create %s %v: %v", name, items, err)
	}
	return flt.(T)
}

// produced runs a producer and returns its symbols.
func produced(p Producer, deps *RuntimeDeps, timeMS int64) ([]string, *errs.Error) {
	prod, err := p.Produce(deps, timeMS)
	if err != nil {
		return nil, err
	}
	return prod.Symbols, nil
}

func wantPairs(t *testing.T, what string, got []string, err *errs.Error, want ...string) {
	t.Helper()
	if err != nil {
		t.Fatalf("%s: %v", what, err.Short())
	}
	if !slices.Equal(got, want) {
		t.Fatalf("%s = %v, want %v", what, got, want)
	}
}

var (
	testIndex = refdata.IndexGroup("000300.SH")
	testBank  = refdata.SectorGroup("SW2021", "801780.SI")
	testFood  = refdata.SectorGroup("SW2021", "801120.SI")
)

func testMemberships() *refdata.MembershipIndex {
	return refdata.NewMembershipIndex([]*refdata.Membership{
		{Group: testIndex, Sid: 101, StartMS: 10 * refDay},
		{Group: testIndex, Sid: 102, StartMS: 50 * refDay},                     // added at day 50
		{Group: testIndex, Sid: 103, StartMS: 10 * refDay, EndMS: 50 * refDay}, // removed at day 50
		{Group: refdata.GroupRiskWarning, Sid: 101, StartMS: 30 * refDay, EndMS: 60 * refDay},
		{Group: refdata.GroupSuspended, Sid: 102, StartMS: 70 * refDay, EndMS: 72 * refDay},
		{Group: testBank, Sid: 101, StartMS: 0},
		{Group: testFood, Sid: 102, StartMS: 0, EndMS: 40 * refDay},
		{Group: testBank, Sid: 102, StartMS: 40 * refDay}, // reclassified at day 40
	})
}

var testSids = map[string]int32{"A.SH": 101, "B.SH": 102, "C.SH": 103, "D.SH": 104}

func TestMembershipFilterIndexMembersAsOf(t *testing.T) {
	refs := NewRefData()
	refs.SetMembership(testMemberships())
	deps := refDeps(refCatalog(t, testSids), refs)
	all := []string{"D.SH", "C.SH", "B.SH", "A.SH"}
	flt := newTestFilter[*MembershipFilter](t, MembershipFilterName, map[string]interface{}{"include": []string{testIndex}})

	got, err := flt.FilterRuntime(deps, all, 9*refDay)
	wantPairs(t, "before the index history", got, err)
	// the day before the change: the instrument added at day 50 is absent, the removed one still present
	got, err = flt.FilterRuntime(deps, all, 50*refDay-1)
	wantPairs(t, "members before the change", got, err, "C.SH", "A.SH")
	got, err = flt.FilterRuntime(deps, all, 50*refDay)
	wantPairs(t, "members at the change", got, err, "B.SH", "A.SH")
	// the input is not modified and keeps its order
	if !slices.Equal(all, []string{"D.SH", "C.SH", "B.SH", "A.SH"}) {
		t.Fatalf("input modified: %v", all)
	}
}

func TestMembershipFilterExcludesFlagsAsOf(t *testing.T) {
	refs := NewRefData()
	refs.SetMembership(testMemberships())
	deps := refDeps(refCatalog(t, testSids), refs)
	all := []string{"A.SH", "B.SH", "C.SH", "D.SH"}
	flt := newTestFilter[*MembershipFilter](t, MembershipFilterName, map[string]interface{}{
		"exclude": []string{refdata.GroupRiskWarning, refdata.GroupSuspended}})

	got, err := flt.FilterRuntime(deps, all, 30*refDay-1)
	wantPairs(t, "before the risk warning", got, err, "A.SH", "B.SH", "C.SH", "D.SH")
	got, err = flt.FilterRuntime(deps, all, 30*refDay)
	wantPairs(t, "under risk warning", got, err, "B.SH", "C.SH", "D.SH")
	got, err = flt.FilterRuntime(deps, all, 60*refDay)
	wantPairs(t, "risk warning lifted", got, err, "A.SH", "B.SH", "C.SH", "D.SH")
	got, err = flt.FilterRuntime(deps, all, 71*refDay)
	wantPairs(t, "suspended", got, err, "A.SH", "C.SH", "D.SH")

	// include and exclude together: index members that are not under risk warning
	both := newTestFilter[*MembershipFilter](t, MembershipFilterName, map[string]interface{}{
		"include": []string{testIndex}, "exclude": []string{refdata.GroupRiskWarning}})
	got, err = both.FilterRuntime(deps, all, 45*refDay)
	wantPairs(t, "index without risk warning", got, err, "C.SH")
}

func TestMembershipFilterSectorPrefixAndGroups(t *testing.T) {
	refs := NewRefData()
	refs.SetMembership(testMemberships())
	deps := refDeps(refCatalog(t, testSids), refs)
	all := []string{"A.SH", "B.SH", "C.SH", "D.SH"}
	prefix := refdata.SectorPrefix("SW2021")

	classified := newTestFilter[*MembershipFilter](t, MembershipFilterName, map[string]interface{}{"include": []string{prefix}})
	got, err := classified.FilterRuntime(deps, all, 20*refDay)
	wantPairs(t, "instruments with a sector", got, err, "A.SH", "B.SH")

	noBank := newTestFilter[*MembershipFilter](t, MembershipFilterName, map[string]interface{}{"exclude": []string{testBank}})
	got, err = noBank.FilterRuntime(deps, all, 40*refDay-1)
	wantPairs(t, "banks dropped before the reclassification", got, err, "B.SH", "C.SH", "D.SH")
	got, err = noBank.FilterRuntime(deps, all, 40*refDay)
	wantPairs(t, "banks dropped after the reclassification", got, err, "C.SH", "D.SH")
}

func TestMembershipFilterUnknownGroup(t *testing.T) {
	refs := NewRefData()
	refs.SetMembership(testMemberships())
	deps := refDeps(refCatalog(t, testSids), refs)
	all := []string{"A.SH", "B.SH"}
	ghost := refdata.FlagGroup("ghost")

	strict := newTestFilter[*MembershipFilter](t, MembershipFilterName, map[string]interface{}{"exclude": []string{ghost}})
	if _, err := strict.FilterRuntime(deps, all, 20*refDay); err == nil || err.Code != core.ErrBadConfig ||
		!strings.Contains(err.Short(), ghost+" has no stored rows") {
		t.Fatalf("group without rows = %v, want a config error naming it", err)
	}
	if _, err := newTestFilter[*MembershipFilter](t, MembershipFilterName, map[string]interface{}{
		"include": []string{"sector:NONE:"}}).FilterRuntime(deps, all, 20*refDay); err == nil {
		t.Fatal("a prefix without any stored group must be an error")
	}
	lenient := newTestFilter[*MembershipFilter](t, MembershipFilterName, map[string]interface{}{
		"exclude": []string{ghost}, "unknown_group": "ignore"})
	got, err := lenient.FilterRuntime(deps, all, 20*refDay)
	wantPairs(t, "ignored unknown group", got, err, "A.SH", "B.SH")
}

// The evaluation time is the time of the refresh, never the wall clock: a refresh at a historical time answers
// for that time whatever the runtime clock says, and without any time the filter refuses to guess.
func TestMembershipFilterUsesTheEvaluationTime(t *testing.T) {
	refs := NewRefData()
	refs.SetMembership(testMemberships())
	deps := refDeps(refCatalog(t, testSids), refs)
	all := []string{"A.SH", "B.SH", "C.SH"}
	flt := newTestFilter[*MembershipFilter](t, MembershipFilterName, map[string]interface{}{"include": []string{testIndex}})

	// the wall clock is decades after the test data: a filter reading "now" would return A and B
	got, err := flt.FilterRuntime(deps, all, 20*refDay)
	wantPairs(t, "historical refresh", got, err, "A.SH", "C.SH")

	if _, err = flt.FilterRuntime(deps, all, 0); err == nil || err.Code != core.ErrRunTime {
		t.Fatalf("refresh without a time = %v, want an error", err)
	}
	// without a refresh time the back-test clock is the evaluation time
	clock := btime.NewClockState(true, nil)
	clock.SetTimeMS(55 * refDay)
	deps.Clock = clock
	got, err = flt.FilterRuntime(deps, all, 0)
	wantPairs(t, "back-test clock", got, err, "A.SH", "B.SH")
	// an explicit refresh time wins over the clock
	got, err = flt.FilterRuntime(deps, all, 20*refDay)
	wantPairs(t, "refresh time over clock", got, err, "A.SH", "C.SH")
}

func TestMembershipFilterConfigErrors(t *testing.T) {
	cases := []struct {
		items map[string]interface{}
		want  string
	}{
		{map[string]interface{}{}, "include or exclude is required"},
		{map[string]interface{}{"include": []string{"000300.SH"}}, "bad group"},
		{map[string]interface{}{"exclude": []string{":x"}}, "bad group"},
		{map[string]interface{}{"exclude": []string{" flag:st"}}, "bad group"},
		{map[string]interface{}{"include": []string{testIndex}, "unknown_group": "warn"}, "unknown_group must be"},
	}
	for _, c := range cases {
		_, err := CreateFilter(&config.CommonPairFilter{Name: MembershipFilterName, Items: c.items}, true)
		if err == nil || err.Code != core.ErrBadConfig || !strings.Contains(err.Short(), c.want) {
			t.Errorf("config %v = %v, want a config error with %q", c.items, err, c.want)
		}
	}
	// a filter that needs runtime state says so on the dependency-free entry points
	flt := newTestFilter[*MembershipFilter](t, MembershipFilterName, map[string]interface{}{"include": []string{testIndex}})
	if _, err := flt.Filter(nil, 1); err == nil {
		t.Fatal("Filter without runtime dependencies must fail")
	}
	if _, err := flt.Produce(nil, 1); err == nil {
		t.Fatal("Produce without runtime dependencies must fail")
	}
}

// lookupVenue answers single-market lookups from its table, like a venue whose markets are loaded.
type lookupVenue struct{ *pairVenue }

func (v *lookupVenue) GetMarket(symbol string) (*banexg.Market, *errs.Error) {
	if market := v.table[symbol]; market != nil {
		return market, nil
	}
	return nil, errs.NewMsg(core.ErrInvalidSymbol, "no market %s", symbol)
}

// As the producer the filter yields the constituents at the evaluation time that the scoped market's venue
// lists, in symbol order; the chain after it runs per market.
func TestMembershipFilterProducesTheUniverse(t *testing.T) {
	feed := &lookupVenue{newPairVenue("feed", "", sharePair("AAPL", "XNAS", 0.01), sharePair("MSFT", "XNAS", 0.01),
		sharePair("NVDA", "XNAS", 0.01), sharePair("TSLA", "XNAS", 0.01))}
	binance := newPairVenue("binance", banexg.MarketLinear, perpPair("BTC/USDT:USDT", "BTC", "USDT"))
	markets := &exg.Markets{}
	markets.AddMarket(&exg.MarketCtx{Label: "crypto", Type: banexg.MarketLinear, Quotes: []string{"USDT"}}, binance, binance)
	stocks := markets.AddMarket(&exg.MarketCtx{Label: "us_stock", Assets: []string{banexg.AssetStock}}, feed, feed)
	catalog := syncedCatalog(t, markets)
	sid := func(symbol string) int32 {
		ins, err := catalog.Resolve(symbol)
		if err != nil {
			t.Fatal(err)
		}
		return ins.ID
	}
	group := refdata.IndexGroup("NDX")
	refs := NewRefData()
	refs.SetMembership(refdata.NewMembershipIndex([]*refdata.Membership{
		{Group: group, Sid: sid("NVDA"), StartMS: 10 * refDay},
		{Group: group, Sid: sid("AAPL"), StartMS: 10 * refDay},
		{Group: group, Sid: sid("TSLA"), StartMS: 50 * refDay},
		{Group: group, Sid: sid("MSFT"), StartMS: 10 * refDay, EndMS: 50 * refDay},
		{Group: group, Sid: sid("BTC/USDT:USDT"), StartMS: 10 * refDay}, // an instrument of another market
		{Group: group, Sid: 999_999, StartMS: 10 * refDay},              // unknown to this runtime
		{Group: refdata.GroupRiskWarning, Sid: sid("AAPL"), StartMS: 60 * refDay},
	}))
	deps := &RuntimeDeps{
		Env:  &rtenv.Env{Core: core.NewStateWith(core.WithMode(core.ModeBacktest)), Symbols: catalog, Markets: markets, Config: config.WrapSnapshot(&config.Config{}, "")},
		Refs: refs}
	flt := newTestFilter[*MembershipFilter](t, MembershipFilterName, map[string]interface{}{
		"include": []string{group}, "exclude": []string{refdata.GroupRiskWarning}})
	var _ IProducer = flt

	scoped := deps.forMarket(stocks)
	got, err := produced(flt, scoped, 20*refDay)
	wantPairs(t, "universe before the change", got, err, "AAPL", "MSFT", "NVDA")
	got, err = produced(flt, scoped, 50*refDay)
	wantPairs(t, "universe after the change", got, err, "AAPL", "NVDA", "TSLA")
	got, err = produced(flt, scoped, 60*refDay)
	wantPairs(t, "universe without the risk warning", got, err, "NVDA", "TSLA")

	// a constituent the venue no longer lists is not produced
	delete(feed.table, "NVDA")
	if _, loadErr := feed.LoadMarkets(true, nil); loadErr != nil {
		t.Fatal(loadErr)
	}
	got, err = produced(flt, scoped, 20*refDay)
	wantPairs(t, "universe of listed constituents", got, err, "AAPL", "MSFT")

	if _, err = flt.Produce(deps, 20*refDay); err == nil || err.Code != core.ErrExgNotInit {
		t.Fatalf("producer without a scoped venue = %v", err)
	}
	onlyExclude := newTestFilter[*MembershipFilter](t, MembershipFilterName, map[string]interface{}{"exclude": []string{group}})
	if _, err = onlyExclude.Produce(scoped, 20*refDay); err == nil || err.Code != core.ErrBadConfig {
		t.Fatalf("producer without include = %v", err)
	}

	// the filter chain reaches the filter per market, and instruments of every market resolve in their own
	chain := []IFilter{newTestFilter[*MembershipFilter](t, MembershipFilterName, map[string]interface{}{"include": []string{group}})}
	got, err = FilterPairs(chain, deps, []string{"TSLA", "MSFT", "BTC/USDT:USDT", "AAPL"}, 20*refDay)
	wantPairs(t, "chain over two markets", got, err, "BTC/USDT:USDT", "MSFT", "AAPL")
}

func TestTradedLastSession(t *testing.T) {
	bars := map[string]lastBar{
		"A": {timeMS: 5 * refDay, volume: 10, calID: "XSHG"},
		"B": {timeMS: 4 * refDay, volume: 10, calID: "XSHG"}, // no bar while its peers traded
		"C": {timeMS: 5 * refDay, volume: 0, calID: "XSHG"},  // a bar without volume
		"E": {timeMS: 3 * refDay, volume: 7, calID: "XNAS"},  // another calendar: its own last session
		"F": {timeMS: 6 * refDay, volume: 0, calID: "XNAS"},  // a later bar without volume is not a session
	}
	got := tradedLastSession([]string{"F", "E", "D", "C", "B", "A"}, bars)
	wantPairs(t, "traded last session", got, nil, "E", "A")
	wantPairs(t, "no bars", tradedLastSession([]string{"A"}, nil), nil)

	if _, err := CreateFilter(&config.CommonPairFilter{Name: TradedFilterName, Items: map[string]interface{}{"timeframe": "xx"}}, true); err == nil {
		t.Fatal("a bad timeframe must be a config error")
	}
	flt := newTestFilter[*TradedFilter](t, TradedFilterName, map[string]interface{}{"timeframe": "1d"})
	if _, err := flt.FilterRuntime(refDeps(refCatalog(t, testSids), nil), []string{"A.SH"}, refDay); err == nil || err.Code != core.ErrExgNotInit {
		t.Fatalf("traded filter without a venue = %v", err)
	}
}
