package source

import (
	"context"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/schemas"

	"github.com/banbox/banbot/config"
	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/internal/testutil"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/refdata"
	"github.com/banbox/banbot/orm/series"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

const refDay = int64(86_400_000)

// refTestVenue is a data venue with every reference capability, serving fixed data and counting requests.
type refTestVenue struct {
	banexg.Venue
	id       string
	groups   map[string][]*banexg.GroupSnapshot // group -> snapshots
	curves   []*banexg.YieldCurve
	bars     map[string][]*banexg.Kline // symbol -> daily bars
	swaps    []*banexg.SwapRate
	bonds    map[string]*banexg.BondInfo // symbol -> terms
	requests []string
}

func (v *refTestVenue) FetchBondInfo(symbol string, _ map[string]interface{}) (*banexg.BondInfo, *errs.Error) {
	v.requests = append(v.requests, "bond "+symbol)
	info, ok := v.bonds[symbol]
	if !ok {
		return nil, errs.NewMsg(errs.CodeParamInvalid, "unknown bond %s", symbol)
	}
	return info, nil
}

func (v *refTestVenue) Info() *banexg.ExgInfo { return &banexg.ExgInfo{ID: v.id} }

func (v *refTestVenue) FetchGroups(kind string, _ map[string]interface{}) ([]*banexg.GroupInfo, *errs.Error) {
	v.requests = append(v.requests, "groups "+kind)
	var out []*banexg.GroupInfo
	for group := range v.groups {
		if strings.HasPrefix(group, kind+":") {
			out = append(out, &banexg.GroupInfo{Group: group})
		}
	}
	return out, nil
}

func (v *refTestVenue) FetchConstituents(group string, since, until int64, _ map[string]interface{}) (*banexg.Constituents, *errs.Error) {
	v.requests = append(v.requests, "members "+group+" "+strconv.FormatInt(since, 10))
	snaps, ok := v.groups[group]
	if !ok {
		return nil, errs.NewMsg(errs.CodeNotSupport, "group %s is not served", group)
	}
	res := &banexg.Constituents{Group: group, Snapshot: true}
	for _, snap := range snaps {
		if snap.Time >= since && snap.Time <= until {
			res.Snapshots = append(res.Snapshots, snap)
		}
	}
	return res, nil
}

func (v *refTestVenue) FetchYieldCurves(curve string, since int64, _ int, _ map[string]interface{}) ([]*banexg.YieldCurve, *errs.Error) {
	v.requests = append(v.requests, "curve "+curve+" "+strconv.FormatInt(since, 10))
	var out []*banexg.YieldCurve
	for _, c := range v.curves {
		if c.Time >= since {
			out = append(out, c)
		}
	}
	return out, nil
}

func (v *refTestVenue) GetMarket(symbol string) (*banexg.Market, *errs.Error) {
	if _, ok := v.bars[symbol]; ok {
		base, quote, _ := strings.Cut(symbol, "/")
		return &banexg.Market{Symbol: symbol, Base: base, Quote: quote}, nil
	}
	return nil, errs.NewMsg(errs.CodeParamInvalid, "no market %s", symbol)
}

func (v *refTestVenue) FetchOHLCV(symbol, _ string, since int64, limit int, params map[string]interface{}) ([]*banexg.Kline, *errs.Error) {
	v.requests = append(v.requests, "bars "+symbol+" "+strconv.FormatInt(since, 10))
	until, _ := params[banexg.ParamUntil].(int64)
	var out []*banexg.Kline
	for _, bar := range v.bars[symbol] {
		if bar.Time >= since && (until <= 0 || bar.Time < until) && len(out) < limit {
			out = append(out, bar)
		}
	}
	return out, nil
}

func (v *refTestVenue) FetchSwapRates(symbols []string, _ map[string]interface{}) ([]*banexg.SwapRate, *errs.Error) {
	v.requests = append(v.requests, "swaps")
	var out []*banexg.SwapRate
	for _, rate := range v.swaps {
		if slices.Contains(symbols, rate.Symbol) {
			out = append(out, rate)
		}
	}
	return out, nil
}

func (v *refTestVenue) count(prefix string) int {
	n := 0
	for _, req := range v.requests {
		if strings.HasPrefix(req, prefix) {
			n++
		}
	}
	return n
}

func refSnap(timeMS int64, symbols ...string) *banexg.GroupSnapshot {
	snap := &banexg.GroupSnapshot{Time: timeMS}
	for _, symbol := range symbols {
		snap.Members = append(snap.Members, &banexg.GroupMember{Symbol: symbol})
	}
	return snap
}

func TestRefSeriesSourcesAreRegisteredAndFetchThroughCapabilities(t *testing.T) {
	catalog, err := RuntimeCatalogFromRegisteredSources()
	if err != nil {
		t.Fatal(err)
	}
	names := catalog.ListDataSources()
	for _, name := range []string{refdata.SeriesSourceYieldCurve, refdata.SeriesSourceSwapRate, refdata.SeriesSourceFXRate} {
		if !slices.Contains(names, name) {
			t.Fatalf("data source %s is not registered: %v", name, names)
		}
	}
	d := refDay
	today := time.Now().UnixMilli() / d * d
	venue := &refTestVenue{id: "refv",
		curves: []*banexg.YieldCurve{{Time: 10 * d, Yields: map[string]float64{"10Y": 0.04}}, {Time: 11 * d, Yields: map[string]float64{"10Y": 0.041}}},
		bars:   map[string][]*banexg.Kline{"EUR/USD": {{Time: 10 * d, Close: 1.1}, {Time: 11 * d, Close: 1.2}}},
		swaps:  []*banexg.SwapRate{{Symbol: "EUR/USD", Long: -0.03, Short: 0.01}},
	}
	deps := &testEnv{markets: exgmarket.MarketsOf(venue)}
	ctx := context.Background()

	curve := newYieldCurveSource()
	curveIns := refdata.YieldCurveInstrument("refv", "par", "USD")
	curveIns.ID = 31
	sub := &orm.Subscription{Source: refdata.SeriesSourceYieldCurve, Ins: curveIns, TimeFrame: "1d"}
	if rows, err := curve.FetchHistory(ctx, sub, 0, 20*d); err != nil || rows != nil {
		t.Fatalf("an unbound source must not download: %v %v", rows, err)
	}
	curve.BindEnv(deps)
	rows, err2 := curve.FetchHistory(ctx, sub, 11*d, 20*d)
	if err2 != nil || len(rows) != 1 || rows[0].TimeMS != 11*d || rows[0].Values["y10y"] != 0.041 {
		t.Fatalf("curve rows = %+v err=%v", rows, err2)
	}
	// a curve of another venue is not served by this one
	other := refdata.YieldCurveInstrument("elsewhere", "par", "USD")
	other.ID = 32
	if rows, err := curve.FetchHistory(ctx, &orm.Subscription{Ins: other}, 0, 20*d); err != nil || len(rows) != 0 {
		t.Fatalf("a curve of another venue: %v %v", rows, err)
	}

	fx := newFXRateSource()
	fx.BindEnv(deps)
	pair := refdata.FXInstrument("EUR", "USD")
	pair.ID = 33
	rows, err2 = fx.FetchHistory(ctx, &orm.Subscription{Ins: pair}, 10*d, 12*d)
	if err2 != nil || len(rows) != 2 || rows[1].EndMS != 12*d || rows[1].Values[refdata.FieldFXRate] != 1.2 {
		t.Fatalf("fx rows = %+v err=%v", rows, err2)
	}
	unknown := refdata.FXInstrument("AAA", "BBB")
	unknown.ID = 34
	if rows, err := fx.FetchHistory(ctx, &orm.Subscription{Ins: unknown}, 10*d, 12*d); err != nil || len(rows) != 0 {
		t.Fatalf("a pair no venue lists: %v %v", rows, err)
	}

	swap := newSwapRateSource()
	swap.BindEnv(deps)
	swapIns := &orm.Instrument{ID: 35, Symbol: "EUR/USD", Scope: "refv"}
	rows, err2 = swap.FetchHistory(ctx, &orm.Subscription{Ins: swapIns}, today, today+d)
	if err2 != nil || len(rows) != 1 || rows[0].TimeMS != today || rows[0].Values[refdata.FieldSwapLong] != -0.03 {
		t.Fatalf("swap rows = %+v err=%v", rows, err2)
	}
	if rows, err := swap.FetchHistory(ctx, &orm.Subscription{Ins: swapIns}, today-30*d, today-20*d); err != nil || len(rows) != 0 {
		t.Fatalf("swap rates have no history: %v %v", rows, err)
	}
	// a venue without the capabilities yields nothing and no error
	bare := &testEnv{markets: exgmarket.MarketsOf(&refBareTestVenue{})}
	curve.BindEnv(bare)
	swap.BindEnv(bare)
	if rows, err := curve.FetchHistory(ctx, &orm.Subscription{Ins: other}, 0, 20*d); err != nil || len(rows) != 0 {
		t.Fatalf("curve from a bare venue: %v %v", rows, err)
	}
	if rows, err := swap.FetchHistory(ctx, &orm.Subscription{Ins: swapIns}, today, today+d); err != nil || len(rows) != 0 {
		t.Fatalf("swap from a bare venue: %v %v", rows, err)
	}
}

type refBareTestVenue struct{ banexg.Venue }

func (v *refBareTestVenue) Info() *banexg.ExgInfo { return &banexg.ExgInfo{ID: "bare"} }

func TestRealDBQuestReferenceSync(t *testing.T) {
	refRealDBSync(t, "BANBOT_TEST_QDB_URL", "questdb")
}

func TestRealDBTimescaleReferenceSync(t *testing.T) {
	refRealDBSync(t, "BANBOT_TEST_PG_URL", "timescale")
}

func refRealDBSync(t *testing.T, env, dbType string) {
	testutil.RequireIntegration(t)
	url := os.Getenv(env)
	if url == "" {
		t.Skipf("set %s to run this test against a real %s", env, dbType)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	dataDir := filepath.Join(os.TempDir(), "banbot-realdb")
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if resolved, err := filepath.EvalSymlinks(dataDir); err == nil {
		dataDir = resolved
	}
	dbCfg := &config.DatabaseConfig{Url: url, DbType: dbType, AutoCreate: true, MaxPoolSize: 30}
	storage, err := ormStorage.OpenStorage(ctx, dbCfg, dataDir)
	if err != nil {
		t.Fatalf("open %s: %v", dbType, err)
	}
	t.Cleanup(storage.Close)
	if err := storage.EnsureSchema(ctx, dbCfg, schemas.RefSteps()); err != nil {
		t.Fatalf("ensure schema: %v", err)
	}

	run := strings.ToUpper(strconv.FormatInt(time.Now().UnixNano(), 36))
	d := refDay
	now := int64(19_500) * d
	venueID := "rv" + strings.ToLower(run)
	index, sector := refdata.IndexGroup("I"+run), refdata.SectorGroup("S"+run, "10")
	base, quote := "E"+run, "U"+run
	venue := &refTestVenue{id: venueID,
		groups: map[string][]*banexg.GroupSnapshot{
			index:  {refSnap(now-40*d, "A", "B"), refSnap(now-10*d, "A", "C", "NOPE")},
			sector: {refSnap(now-40*d, "B")},
		},
		curves: []*banexg.YieldCurve{{Time: now - 2*d, Yields: map[string]float64{"10Y": 0.04}}, {Time: now - d, Yields: map[string]float64{"10Y": 0.041}}},
		bars:   map[string][]*banexg.Kline{base + "/" + quote: {{Time: now - 2*d, Close: 1.1}, {Time: now - d, Close: 1.2}}},
		bonds:  map[string]*banexg.BondInfo{"B1" + run: ormtest.TestBondInfo()},
	}
	venue.bonds["B1"+run].Symbol = "B1" + run
	markets := exgmarket.MarketsOf(venue)
	catalog := ormCatalog.NewCatalogWithStorage(storage, ormCatalog.NewSIDAllocatorForStorage(storage.Identity(), dataDir), venueID)
	if err := ormCatalog.BindExSymbolRecoveryDir(catalog, t.TempDir()); err != nil {
		t.Fatal(err)
	}
	sidBase := int32(1_200_000_000 + rand.New(rand.NewSource(time.Now().UnixNano())).Intn(800_000_000))
	for i, symbol := range []string{"A", "B", "C"} {
		catalog.Cache(&orm.Instrument{ID: sidBase + int32(i), Scope: venueID, Symbol: symbol, Asset: banexg.AssetStock, Kind: orm.KindSpot})
	}
	bondIns := &orm.Instrument{ID: sidBase + 3, Scope: venueID, Symbol: "B1" + run, Asset: banexg.AssetBond, Kind: orm.KindSpot}
	catalog.Cache(bondIns)
	catalog.Cache(&orm.Instrument{ID: sidBase + 4, Scope: venueID, Symbol: "B2" + run, Asset: banexg.AssetBond, Kind: orm.KindSpot})
	opts := RefSyncOptions{NowMS: now, Bonds: true, Groups: []string{index, "index:unserved" + run}, GroupKinds: []string{banexg.GroupSector},
		Curves:  []RefCurve{{Source: venueID, Curve: "par" + run, Currency: "USD"}, {Source: "elsewhere", Curve: "x", Currency: "USD"}},
		FXPairs: []RefFXPair{{Base: base, Quote: quote}, {Base: "NO" + run, Quote: quote}}, HistoryStartMS: now - 30*d, Memo: &RefSyncMemo{}}

	report, syncErr := SyncReferenceData(ctx, storage, catalog, markets, opts)
	if syncErr != nil {
		t.Fatal(syncErr)
	}
	byName := func(r *RefSyncReport) map[string]*RefSyncItem {
		out := map[string]*RefSyncItem{}
		for _, item := range r.Items {
			out[item.Kind+" "+item.Name] = item
		}
		return out
	}
	items := byName(report)
	curveSymbol, pairSymbol := "YC:"+venueID+":par"+run, base+"/"+quote
	if it := items["membership "+index]; it == nil || it.Err != nil || it.Written != 3 || it.Unknown != 1 || it.Source != venueID {
		t.Fatalf("index item = %+v", it)
	}
	if it := items["membership "+sector]; it == nil || it.Err != nil || it.Written != 1 {
		t.Fatalf("sector item (listed by kind) = %+v", it)
	}
	if it := items["membership index:unserved"+run]; it != nil {
		t.Fatalf("a group the venue does not serve is not an item of that venue: %+v", it)
	}
	if it := items[refdata.SeriesSourceYieldCurve+" "+curveSymbol]; it == nil || it.Err != nil || it.Written != 2 {
		t.Fatalf("curve item = %+v", it)
	}
	if it := items[refdata.SeriesSourceFXRate+" "+pairSymbol]; it == nil || it.Err != nil || it.Written != 2 {
		t.Fatalf("fx item = %+v", it)
	}
	if it := items[refdata.SeriesSourceFXRate+" NO"+run+"/"+quote]; it == nil || !exgvenue.IsNotSupported(it.Err) {
		t.Fatalf("a pair no venue lists must be reported: %+v", it)
	}
	if it := items[refdata.SeriesSourceBondInfo+" "+venueID+":B1"+run]; it == nil || it.Err != nil || it.Written != 1 {
		t.Fatalf("bond item = %+v", it)
	}
	if it := items[refdata.SeriesSourceBondInfo+" "+venueID+":B2"+run]; it == nil || it.Err == nil {
		t.Fatalf("a bond the venue does not know must fail alone: %+v", it)
	}
	if len(report.Failed()) != 2 {
		t.Fatalf("failed items = %d, want the unknown pair and the unknown bond", len(report.Failed()))
	}

	// what was stored
	q, conn, connErr := storage.Conn(ctx)
	if connErr != nil {
		t.Fatal(connErr)
	}
	defer conn.Release()
	if got, err := refdata.On(q).MembersAt(ctx, index, now-20*d); err != nil || !slices.Equal(got, []int32{sidBase, sidBase + 1}) {
		t.Fatalf("index members before the second snapshot = %v err=%v", got, err)
	}
	if got, err := refdata.On(q).MembersAt(ctx, index, now); err != nil || !slices.Equal(got, []int32{sidBase, sidBase + 2}) {
		t.Fatalf("index members now = %v err=%v", got, err)
	}
	if got, err := refdata.On(q).MembersAt(ctx, index, now-41*d); err != nil || len(got) != 0 {
		t.Fatalf("no history is invented before the first snapshot: %v err=%v", got, err)
	}
	pairIns := catalog.Get(orm.ScopeCustom, pairSymbol)
	if pairIns == nil || pairIns.ID <= 0 || catalog.Get(orm.ScopeCustom, curveSymbol) == nil {
		t.Fatalf("the pair and curve instruments must be registered: %+v", pairIns)
	}
	store := series.NewSeriesStore(series.NewSeriesRepo(storage))
	// QuestDB WAL tables are visible asynchronously: wait for the row instead of trusting one read.
	var bondFacts refdata.BondFacts
	for deadline, ok := time.Now().Add(20*time.Second), false; !ok; time.Sleep(100 * time.Millisecond) {
		var err *errs.Error
		if bondFacts, ok, err = refdata.LoadBondFacts(ctx, store, bondIns); err != nil || time.Now().After(deadline) {
			if !ok {
				t.Fatalf("stored bond terms not visible: %v", err)
			}
		}
	}
	if bondFacts.Face != 1000 || bondFacts.Freq != 2 {
		t.Fatalf("stored bond terms = %+v", bondFacts)
	}
	rates := refdata.NewFXRates(context.Background(), refdata.FXOptions{Loader: refdata.NewFXStoreLoader(store, catalog, refdata.FXStoreOptions{})})
	if v, ok := rates.Rate(base, quote, now); !ok || v != 1.2 {
		t.Fatalf("stored rate = %v %v", v, ok)
	}
	if v, ok := rates.Rate(quote, base, now-d); !ok || v != 1/1.1 {
		t.Fatalf("inverse of the stored rate = %v %v", v, ok)
	}

	// a second run inside MaxAge asks no venue for anything
	membersBefore, curvesBefore, barsBefore := venue.count("members"), venue.count("curve"), venue.count("bars")
	opts.NowMS = now + 3600_000
	report, syncErr = SyncReferenceData(ctx, storage, catalog, markets, opts)
	if syncErr != nil {
		t.Fatal(syncErr)
	}
	items = byName(report)
	if !items["membership "+index].Skipped || !items[refdata.SeriesSourceYieldCurve+" "+curveSymbol].Skipped || !items[refdata.SeriesSourceFXRate+" "+pairSymbol].Skipped {
		t.Fatalf("fresh items must be skipped: %+v", report.Items)
	}
	if venue.count("members") != membersBefore || venue.count("curve") != curvesBefore || venue.count("bars") != barsBefore {
		t.Fatalf("a fresh run asked the venue: %v", venue.requests)
	}

	// two days later: only the tail is asked for
	venue.groups[index] = append(venue.groups[index], refSnap(now+d, "A"))
	venue.curves = append(venue.curves, &banexg.YieldCurve{Time: now + d, Yields: map[string]float64{"10Y": 0.042}})
	venue.requests = nil
	opts.NowMS = now + 2*d
	report, syncErr = SyncReferenceData(ctx, storage, catalog, markets, opts)
	if syncErr != nil || len(report.Failed()) != 2 {
		t.Fatalf("third run: err=%v failed=%+v", syncErr, report.Failed())
	}
	if !slices.Contains(venue.requests, "members "+index+" "+strconv.FormatInt(now-10*d+1, 10)) {
		t.Fatalf("the index must be asked from after its last snapshot: %v", venue.requests)
	}
	if !slices.Contains(venue.requests, "curve par"+run+" "+strconv.FormatInt(now-7*d, 10)) {
		t.Fatalf("the curve must be asked from 7 days before its stored end: %v", venue.requests)
	}
	if got, err := refdata.On(q).MembersAt(ctx, index, now+2*d); err != nil || !slices.Equal(got, []int32{sidBase}) {
		t.Fatalf("index members after the third snapshot = %v err=%v", got, err)
	}
}
