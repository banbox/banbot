package data

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/refdata"
	ormSeries "github.com/banbox/banbot/orm/series"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// Scheduled sync of reference data: group membership (index constituents, sectors, flags), yield curves, FX
// rates and swap rates. It is not part of the bar download: reference data changes about once a day, so the
// composition root runs SyncReferenceData at start-up and then on its own interval (StartReferenceSync). Every
// item has a watermark, so a run that finds everything fresh sends no request, and a run after a long pause
// asks only for what is missing.

// RefCurve names a yield curve to keep: the venue that publishes it, its name there and its currency.
type RefCurve struct {
	Source   string
	Curve    string
	Currency string
}

// RefFXPair names a currency pair to keep rates of. Source restricts the venue ("" = the first data venue that
// lists BASE/QUOTE).
type RefFXPair struct {
	Base   string
	Quote  string
	Source string
}

// RefSyncOptions selects what SyncReferenceData keeps up to date. The zero value syncs nothing.
type RefSyncOptions struct {
	// NowMS is the time to sync through; 0 = the wall clock.
	NowMS int64
	// MaxAgeMS: an item synced less than this ago is skipped. 0 = 20 hours.
	MaxAgeMS int64
	// HistoryStartMS is where the first sync of a curve or an FX pair starts; 0 = 10 years before NowMS.
	HistoryStartMS int64

	// Groups are membership groups to sync from every data venue that serves them ("index:000300.SH",
	// "flag:risk_warning").
	Groups []string
	// GroupKinds syncs every group of a kind that a venue lists (banexg.GroupSector: all sectors).
	// GroupParams is passed to the venue's group listing (e.g. the classification scheme).
	GroupKinds  []string
	GroupParams map[string]interface{}

	Curves  []RefCurve
	FXPairs []RefFXPair
	// SwapRates stores today's overnight financing rates of the instruments of every market whose data venue
	// publishes them.
	SwapRates bool
}

// RefSyncItem is the outcome of one item of a run.
type RefSyncItem struct {
	Kind    string // "membership", orm.SeriesSourceYieldCurve, orm.SeriesSourceFXRate, orm.SeriesSourceSwapRate
	Name    string // group, curve symbol, pair, or market label
	Source  string // venue id
	Written int
	Skipped bool // fresh enough, nothing asked
	Unknown int  // membership: symbols of the venue that are not in the catalog
	Err     *errs.Error
}

// RefSyncReport is the outcome of SyncReferenceData.
type RefSyncReport struct {
	NowMS int64
	Items []*RefSyncItem
}

// Failed returns the items that ended with an error.
func (r *RefSyncReport) Failed() []*RefSyncItem {
	var out []*RefSyncItem
	if r != nil {
		for _, item := range r.Items {
			if item.Err != nil {
				out = append(out, item)
			}
		}
	}
	return out
}

const (
	refSyncDefaultMaxAgeMS = int64(20 * 3600 * 1000)
	refSyncDefaultHistory  = int64(10 * 365 * 86_400_000)
	refSyncKindMembership  = "membership"
)

// refSeriesSynced remembers when a series item of a storage was last synced by this process: a series has no
// stored "asked through" time apart from its coverage, which ends at the last published day.
var refSeriesSynced sync.Map // storage identity + "\x00" + kind + "\x00" + name -> int64 ms

func refSeriesFresh(storage *ormStorage.Storage, kind, name string, nowMS, maxAgeMS int64) (key string, fresh bool) {
	key = storage.Identity() + "\x00" + kind + "\x00" + name
	if last, ok := refSeriesSynced.Load(key); ok && nowMS >= last.(int64) && nowMS-last.(int64) < maxAgeMS {
		return key, true
	}
	return key, false
}

// SyncReferenceData brings the reference data named by opts up to date from the data venues of markets and
// reports every item. An item that fails does not stop the others; a venue without the capability an item
// needs is not an error for that venue. It needs the catalog's instruments of the venues to be loaded (group
// members are matched to sids through them) and a catalog bound to storage (curve and pair instruments are
// registered in it).
func SyncReferenceData(ctx context.Context, storage *ormStorage.Storage, catalog *ormCatalog.Catalog, markets *exg.Markets, opts RefSyncOptions) (*RefSyncReport, *errs.Error) {
	if storage == nil || catalog == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "reference sync needs a storage and an instrument catalog")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if opts.NowMS <= 0 {
		opts.NowMS = time.Now().UnixMilli()
	}
	if opts.MaxAgeMS <= 0 {
		opts.MaxAgeMS = refSyncDefaultMaxAgeMS
	}
	if opts.HistoryStartMS <= 0 {
		opts.HistoryStartMS = max(opts.NowMS-refSyncDefaultHistory, 1)
	}
	report := &RefSyncReport{NowMS: opts.NowMS}
	run := &refSyncRun{ctx: ctx, storage: storage, catalog: catalog, opts: opts, report: report,
		store: ormSeries.NewSeriesStore(ormSeries.NewSeriesRepo(storage))}
	var venues []banexg.BanExchange
	for _, venue := range markets.DataVenues() {
		if exchange := venue.Exchange(); exchange != nil {
			venues = append(venues, exchange)
		}
	}
	for _, exchange := range venues {
		if ctx.Err() != nil {
			break
		}
		if err := run.memberships(exchange); err != nil {
			return report, err
		}
		run.curves(exchange)
	}
	run.fxPairs(venues)
	if opts.SwapRates {
		for _, market := range markets.List() {
			run.swapRates(market)
		}
	}
	return report, nil
}

type refSyncRun struct {
	ctx     context.Context
	storage *ormStorage.Storage
	catalog *ormCatalog.Catalog
	store   *ormSeries.SeriesStore
	opts    RefSyncOptions
	report  *RefSyncReport
}

func (r *refSyncRun) add(item *RefSyncItem) { r.report.Items = append(r.report.Items, item) }

// memberships syncs the configured groups from one venue. Only a failure to reach the database is returned.
func (r *refSyncRun) memberships(exchange banexg.BanExchange) *errs.Error {
	fetcher, ok := exg.Capability[banexg.ConstituentFetcher](exchange)
	if !ok || (len(r.opts.Groups) == 0 && len(r.opts.GroupKinds) == 0) {
		return nil
	}
	source := exg.VenueID(exchange)
	groups := append([]string(nil), r.opts.Groups...)
	for _, kind := range r.opts.GroupKinds {
		infos, err := fetcher.FetchGroups(kind, r.opts.GroupParams)
		if err != nil {
			if !exg.IsNotSupported(err) {
				r.add(&RefSyncItem{Kind: refSyncKindMembership, Name: kind + ":*", Source: source, Err: err})
			}
			continue
		}
		for _, info := range infos {
			if info != nil && info.Group != "" {
				groups = append(groups, info.Group)
			}
		}
	}
	sort.Strings(groups)
	q, conn, err := r.storage.Conn(r.ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	last := ""
	for _, group := range groups {
		if group == last || r.ctx.Err() != nil {
			continue
		}
		last = group
		item := &RefSyncItem{Kind: refSyncKindMembership, Name: group, Source: source}
		state, err := refdata.On(q).GetMembershipSync(r.ctx, group, source)
		if err != nil {
			item.Err = err
			r.add(item)
			continue
		}
		if state != nil && r.opts.NowMS-state.ThroughMS < r.opts.MaxAgeMS {
			item.Skipped = true
			r.add(item)
			continue
		}
		// A venue that does not serve the group leaves no watermark: remember its answer for this process.
		unservedKey, unserved := refSeriesFresh(r.storage, refSyncKindMembership, source+"\x00"+group, r.opts.NowMS, r.opts.MaxAgeMS)
		if unserved {
			continue
		}
		res, err := refdata.SyncMembership(r.ctx, q, exchange, r.catalog, group, r.opts.NowMS)
		if exg.IsNotSupported(err) {
			refSeriesSynced.Store(unservedKey, r.opts.NowMS)
			continue // another venue serves this group
		}
		if res != nil {
			item.Written, item.Unknown = res.Written, len(res.Unknown)
		}
		item.Err = err
		r.add(item)
	}
	return nil
}

// series runs one series item unless it was synced recently by this process.
func (r *refSyncRun) series(kind, name, source string, sync func() (int, *errs.Error)) {
	item := &RefSyncItem{Kind: kind, Name: name, Source: source}
	key, fresh := refSeriesFresh(r.storage, kind, name, r.opts.NowMS, r.opts.MaxAgeMS)
	if fresh {
		item.Skipped = true
	} else if item.Written, item.Err = sync(); item.Err == nil {
		refSeriesSynced.Store(key, r.opts.NowMS)
	}
	r.add(item)
}

func (r *refSyncRun) curves(exchange banexg.BanExchange) {
	source := exg.VenueID(exchange)
	if !exg.Supports[banexg.YieldCurveFetcher](exchange) {
		return
	}
	for _, curve := range r.opts.Curves {
		if curve.Source != source || r.ctx.Err() != nil {
			continue
		}
		want := refdata.YieldCurveInstrument(curve.Source, curve.Curve, curve.Currency)
		r.series(refdata.SeriesSourceYieldCurve, want.Symbol, source, func() (int, *errs.Error) {
			registered, err := r.catalog.Register(r.ctx, want)
			if err != nil {
				return 0, err
			}
			return refdata.SyncYieldCurve(r.ctx, r.store, exchange, registered[0], r.opts.HistoryStartMS, r.opts.NowMS)
		})
	}
}

func (r *refSyncRun) fxPairs(venues []banexg.BanExchange) {
	for _, pair := range r.opts.FXPairs {
		if r.ctx.Err() != nil {
			return
		}
		want := refdata.FXInstrument(pair.Base, pair.Quote)
		want.Product = pair.Source
		exchange, symbol := refFXVenue(venues, want)
		if exchange == nil {
			r.add(&RefSyncItem{Kind: refdata.SeriesSourceFXRate, Name: want.Symbol, Source: pair.Source, Err: notSupported("fx pair " + want.Symbol)})
			continue
		}
		r.series(refdata.SeriesSourceFXRate, want.Symbol, exg.VenueID(exchange), func() (int, *errs.Error) {
			registered, err := r.catalog.Register(r.ctx, want)
			if err != nil {
				return 0, err
			}
			return refdata.SyncFXRates(r.ctx, r.store, exchange, symbol, registered[0], r.opts.HistoryStartMS, r.opts.NowMS)
		})
	}
}

func (r *refSyncRun) swapRates(market *exg.MarketCtx) {
	exchange := market.DataExchange()
	if exchange == nil || !exg.Supports[banexg.SwapRateFetcher](exchange) {
		return
	}
	r.series(refdata.SeriesSourceSwapRate, market.Label, exg.VenueID(exchange), func() (int, *errs.Error) {
		listed := r.catalog.ListMarket(market)
		instruments := make([]*orm.Instrument, 0, len(listed))
		for _, ins := range listed {
			instruments = append(instruments, ins)
		}
		sort.Slice(instruments, func(i, j int) bool { return instruments[i].ID < instruments[j].ID })
		return refdata.SyncSwapRates(r.ctx, r.store, exchange, instruments, r.opts.NowMS)
	})
}

// StartReferenceSync runs SyncReferenceData now and then every interval until ctx is done or the returned stop
// function is called. opts is read before each run (NowMS 0 = the wall clock of that run), so the caller can
// return the current configuration. onReport receives every run's report and error; it may be nil.
func StartReferenceSync(ctx context.Context, storage *ormStorage.Storage, catalog *ormCatalog.Catalog, markets *exg.Markets,
	opts func() RefSyncOptions, interval time.Duration, onReport func(*RefSyncReport, *errs.Error)) (stop func()) {
	if ctx == nil {
		ctx = context.Background()
	}
	if interval <= 0 {
		interval = time.Hour
	}
	ctx, cancel := context.WithCancel(ctx)
	go func() {
		timer := time.NewTimer(0)
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
				report, err := SyncReferenceData(ctx, storage, catalog, markets, opts())
				if onReport != nil {
					onReport(report, err)
				}
				timer.Reset(interval)
			}
		}
	}()
	return cancel
}
