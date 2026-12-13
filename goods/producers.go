package goods

import (
	"errors"
	"slices"
	"sort"
	"strings"

	"github.com/banbox/banbot/internal/registry"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/refdata"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// Producer names the candidate instruments of one market at one point in time. deps is scoped to the market
// (deps.Market, and deps.Exchange = the market's DATA venue); timeMS is the time of the refresh. A producer
// must answer for timeMS: in a back-test it is the simulated clock, so a producer reading reference data
// (index members, contract chains) reads what was true at timeMS, not what is true now.
//
// Producers are plain values created from configuration: the built-in ones (symbols / index / future / the
// market's listing) and the ones registered with RegisterProducer. A pair filter that can open a pairlist
// (IProducer: VolumePairList, MembershipFilter) is a producer too.
type Producer interface {
	GetName() string
	Produce(deps *FilterContext, timeMS int64) (*Production, *errs.Error)
}

// IProducer is a pair filter that can also produce: the first entry of `pairlists`.
type IProducer interface {
	Filter
	Producer
}

// Production is what a producer returns.
type Production struct {
	// Symbols are the candidate instruments of the market (canonical symbols of the market's venue), in the
	// producer's order.
	Symbols []string
	// Contracts is the futures contract chain metadata behind Symbols, one set per product; nil for producers
	// of other asset kinds.
	Contracts []*ContractSet
}

// Contract is one dated futures contract of a chain.
type Contract struct {
	Symbol        string
	Sid           int32 // 0 until the refresh registered the contract
	ExpiryMS      int64
	DeliveryMonth int // YYYYMM, 0 when the venue does not say
	Main          bool
}

// ContractSet is the contract chain of one futures product at the refresh time. It is the input of the
// continuous-contract roll: comparing the Main of two refreshes tells which contract the dominant one moved to,
// Chain gives the following contracts and their expiries.
type ContractSet struct {
	Product string
	Mode    string // config.FutureModeMain / FutureModeChain
	AsOfMS  int64
	// Main is the dominant contract ("" when the venue names none, e.g. an empty chain).
	Main string
	// Continuous is the symbol of the product's continuous instrument (orm.Instrument.Combined) when main mode
	// yields it ("" when the market has none: the dominant contract is yielded instead). A strategy running on it
	// trades the contract in effect of its roll table (strat.StratJob.Mapped).
	Continuous string
	// Chain is every listed contract of the product ascending by expiry (chain mode: after Depth / MinDays;
	// main mode: the full chain when the venue lists it, else only the main contract).
	Chain []Contract
}

// MainContract returns the dominant contract of the set.
func (c *ContractSet) MainContract() (Contract, bool) {
	for _, item := range c.Chain {
		if item.Main || item.Symbol == c.Main {
			return item, true
		}
	}
	return Contract{}, false
}

// RollChange says that the dominant contract of a product moved between two refreshes.
type RollChange struct {
	Product string
	From    string // "" = the product was not selected before
	To      string // "" = the product is no longer selected
	AtMS    int64  // AsOfMS of the later refresh
}

// DiffContracts lists the products whose dominant contract differs between two refreshes, products ascending.
func DiffContracts(prev, cur []*ContractSet) []RollChange {
	was := make(map[string]*ContractSet, len(prev))
	for _, item := range prev {
		was[item.Product] = item
	}
	now := make(map[string]*ContractSet, len(cur))
	for _, item := range cur {
		now[item.Product] = item
	}
	products := make([]string, 0, len(was)+len(now))
	for product := range was {
		products = append(products, product)
	}
	for product := range now {
		if was[product] == nil {
			products = append(products, product)
		}
	}
	sort.Strings(products)
	var res []RollChange
	for _, product := range products {
		change := RollChange{Product: product}
		if item := was[product]; item != nil {
			change.From = item.Main
		}
		if item := now[product]; item != nil {
			change.To, change.AtMS = item.Main, item.AsOfMS
		}
		if change.From != change.To {
			res = append(res, change)
		}
	}
	return res
}

// ProducerFactory builds a producer from the `args` of a universe (or the items of a pairlist entry).
type ProducerFactory func(args map[string]any) (Producer, *errs.Error)

var producerFactories = registry.New[string, ProducerFactory]("goods.producer")

// RegisterProducer registers a custom producer under a name a universe selects with `producer: <name>`:
//
//	goods.MustRegisterProducer("TopGainers", func(args map[string]any) (goods.Producer, *errs.Error) {
//	    return &topGainers{n: int(args["n"].(int))}, nil
//	})
func RegisterProducer(name string, factory ProducerFactory) error {
	if name == "" {
		return errors.New("producer name must not be empty")
	}
	if factory == nil {
		return errors.New("producer factory must not be nil")
	}
	return producerFactories.Register(name, factory)
}

// MustRegisterProducer is RegisterProducer for init-time registration; it panics on error.
func MustRegisterProducer(name string, factory ProducerFactory) {
	if err := RegisterProducer(name, factory); err != nil {
		panic(err)
	}
}

// UnregisterProducer removes a registered producer factory (for tests and plugin reloads).
func UnregisterProducer(name string) { _ = producerFactories.Unregister(name) }

// GetProducerFactory returns the factory registered under name.
func GetProducerFactory(name string) (ProducerFactory, bool) { return producerFactories.Lookup(name) }

// buildProducer creates the producer a `producer:` name stands for: a registered producer, else a registered
// pair filter that implements IProducer (its `args` are the filter's items).
func buildProducer(name string, args map[string]any, allowEmpty bool) (Producer, *errs.Error) {
	if factory, ok := GetProducerFactory(name); ok {
		producer, err := factory(args)
		if err != nil {
			return nil, err
		}
		if producer == nil {
			return nil, errs.NewMsg(core.ErrBadConfig, "producer %s: the factory returned no producer", name)
		}
		return producer, nil
	}
	if _, ok := GetFilterFactory(name); ok {
		flt, err := CreateFilter(&config.CommonPairFilter{Name: name, Items: args}, allowEmpty)
		if err != nil {
			return nil, err
		}
		if producer, ok := flt.(IProducer); ok {
			return producer, nil
		}
		return nil, errs.NewMsg(core.ErrBadConfig, "producer %s: pair filter %s cannot produce instruments", name, name)
	}
	return nil, errs.NewMsg(core.ErrBadConfig, "unknown producer: %s", name)
}

// symbolsProducer is the explicit list of a universe.
type symbolsProducer struct{ names []string }

func (p *symbolsProducer) GetName() string { return "symbols" }

func (p *symbolsProducer) Produce(deps *FilterContext, _ int64) (*Production, *errs.Error) {
	if deps == nil || deps.Symbols == nil || deps.Market == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "universe symbols need the runtime catalog and a market")
	}
	res := make([]string, 0, len(p.names))
	for _, name := range p.names {
		symbol, err := deps.resolveName(name)
		if err != nil {
			return nil, err
		}
		if !slices.Contains(res, symbol) {
			res = append(res, symbol)
		}
	}
	return &Production{Symbols: res}, nil
}

// resolveName resolves a name written in a universe to the canonical symbol of the scoped market: an unknown
// name is an error, never skipped. The name may carry the market label ("us_stock@AAPL").
func (d *FilterContext) resolveName(name string) (string, *errs.Error) {
	var prefer []string
	if d.ConfigView() != nil {
		prefer = d.ConfigView().QuoteCurrencies()
	}
	refs, err := d.Symbols.FindMarkets(name, []string{d.Market.Label}, prefer...)
	if err != nil {
		return "", errs.NewMsg(err.Code, "market %s universe: %s", d.Market.Label, err.Message())
	}
	return refs[0].Symbol, nil
}

// indexProducer produces the members of an index at the refresh time (the membership store, point-in-time).
type indexProducer struct{ group string }

func (p *indexProducer) GetName() string { return p.group }

func (p *indexProducer) Produce(deps *FilterContext, timeMS int64) (*Production, *errs.Error) {
	flt := &MembershipFilter{BaseFilter: BaseFilter{Name: p.group}, Include: []string{p.group}}
	return flt.Produce(deps, timeMS)
}

// IndexGroup is the membership group id of an index written in a universe ("000300.SH" or "index:000300.SH").
func IndexGroup(index string) string {
	if strings.HasPrefix(index, "index:") {
		return index
	}
	return refdata.IndexGroup(index)
}

// listedProducer produces every instrument the market lists on its data venue.
type listedProducer struct{}

func (listedProducer) GetName() string { return "listed" }

func (listedProducer) Produce(deps *FilterContext, _ int64) (*Production, *errs.Error) {
	if deps == nil || deps.Exchange == nil {
		return nil, errs.NewMsg(core.ErrExgNotInit, "runtime exchange is required to list the instruments of a market")
	}
	return &Production{Symbols: volumeMarketSymbols(deps, deps.Exchange, deps.ConfigView())}, nil
}

// futureProducer produces the dominant contract or the contract chain of futures products.
type futureProducer struct {
	products []string
	mode     string
	depth    int
	minDays  int
}

func (p *futureProducer) GetName() string { return "future:" + strings.Join(p.products, ",") }

const dayMS = int64(86_400_000)

func (p *futureProducer) Produce(deps *FilterContext, timeMS int64) (*Production, *errs.Error) {
	if deps == nil || deps.Market == nil || deps.Exchange == nil {
		return nil, errs.NewMsg(core.ErrExgNotInit, "a futures universe needs a market and its data venue")
	}
	tMS, err := deps.evalTime(p.GetName(), timeMS)
	if err != nil {
		return nil, err
	}
	res := &Production{}
	for _, product := range p.products {
		var chain []Contract
		var main string
		if deps.backTest() {
			chain, main, err = p.fromCatalog(deps, product, tMS)
		} else {
			chain, main, err = p.fromVenue(deps, product)
		}
		if err != nil {
			return nil, err
		}
		set := &ContractSet{Product: product, Mode: p.mode, AsOfMS: tMS, Main: main}
		if p.mode == config.FutureModeChain {
			chain = p.trim(chain, tMS)
			set.Chain = chain
			for _, item := range chain {
				res.Symbols = append(res.Symbols, item.Symbol)
			}
		} else {
			if main == "" {
				return nil, errs.NewMsg(core.ErrRunTime, "market %s: product %s has no dominant contract at %d", deps.Market.Label, product, tMS)
			}
			set.Chain = chain
			if cont := p.continuousOf(deps, product); cont != "" {
				set.Continuous = cont
				res.Symbols = append(res.Symbols, cont)
			} else {
				res.Symbols = append(res.Symbols, main)
			}
		}
		for i := range set.Chain {
			set.Chain[i].Main = set.Chain[i].Symbol == main
		}
		res.Contracts = append(res.Contracts, set)
	}
	res.Symbols = uniqueStrings(res.Symbols)
	return res, nil
}

// continuousOf returns the symbol of the continuous instrument of a product in the market, "" when the catalog
// holds none. Its roll table decides which contract it trades, in back-test, dry-run and live alike.
func (p *futureProducer) continuousOf(deps *FilterContext, product string) string {
	if deps.Symbols == nil {
		return ""
	}
	best := ""
	for _, ins := range deps.Symbols.ListMarket(deps.Market) {
		if ins.Kind == orm.KindFuture && ins.Combined && ins.Product == product && (best == "" || ins.Symbol < best) {
			best = ins.Symbol
		}
	}
	return best
}

// trim applies depth and min_days to an ascending chain.
func (p *futureProducer) trim(chain []Contract, tMS int64) []Contract {
	out := make([]Contract, 0, len(chain))
	for _, item := range chain {
		if p.minDays > 0 && item.ExpiryMS > 0 && item.ExpiryMS-tMS < int64(p.minDays)*dayMS {
			continue
		}
		out = append(out, item)
	}
	if p.depth > 0 && p.depth < len(out) {
		out = out[:p.depth]
	}
	return out
}

func contractOf(market *banexg.Market) Contract {
	item := Contract{Symbol: market.Symbol, ExpiryMS: market.Expiry}
	if market.Futures != nil {
		item.DeliveryMonth = market.Futures.DeliveryMonth
	}
	return item
}

// fromVenue asks the data venue for the contracts listed now (live and dry-run).
func (p *futureProducer) fromVenue(deps *FilterContext, product string) ([]Contract, string, *errs.Error) {
	fetcher, err := exgvenue.Require[banexg.ContractChainFetcher](deps.Exchange)
	if err != nil {
		return nil, "", errs.NewMsg(err.Code, "market %s: a futures universe needs a data venue with a contract chain: %s",
			deps.Market.Label, err.Message())
	}
	params := deps.Market.Params(nil)
	listed, err := fetcher.FetchContracts(product, params)
	if err != nil {
		return nil, "", err
	}
	chain := make([]Contract, 0, len(listed))
	for _, item := range listed {
		if item != nil {
			chain = append(chain, contractOf(item))
		}
	}
	slices.SortStableFunc(chain, func(a, b Contract) int { return compareInt64(a.ExpiryMS, b.ExpiryMS) })
	main := ""
	if p.mode == config.FutureModeMain || len(chain) > 0 {
		mainMarket, mainErr := fetcher.FetchMainContract(product, params)
		if mainErr != nil {
			if p.mode == config.FutureModeMain {
				return nil, "", mainErr
			}
			log.Warn("dominant contract unavailable", zap.String("product", product), zap.String("error", mainErr.Short()))
		} else if mainMarket != nil {
			main = mainMarket.Symbol
			if !slices.ContainsFunc(chain, func(c Contract) bool { return c.Symbol == main }) {
				chain = append(chain, contractOf(mainMarket))
				slices.SortStableFunc(chain, func(a, b Contract) int { return compareInt64(a.ExpiryMS, b.ExpiryMS) })
			}
		}
	}
	return chain, main, nil
}

// fromCatalog rebuilds the chain at a past time from the stored instrument master (listing and expiry dates)
// and names as dominant the contract with the largest turnover in the last session before the time; without
// bars the nearest unexpired contract. A venue only lists what trades now, so a back-test never asks it.
func (p *futureProducer) fromCatalog(deps *FilterContext, product string, tMS int64) ([]Contract, string, *errs.Error) {
	if deps.Symbols == nil {
		return nil, "", errs.NewMsg(core.ErrRunTime, "runtime symbol state is required for a futures universe")
	}
	var chain []Contract
	for _, ins := range deps.Symbols.ListMarket(deps.Market) {
		if ins.Kind != orm.KindFuture || ins.Product != product || ins.Combined {
			continue
		}
		if ins.ListMs > 0 && ins.ListMs > tMS || ins.Expiry > 0 && ins.Expiry <= tMS {
			continue
		}
		chain = append(chain, Contract{Symbol: ins.Symbol, Sid: ins.ID, ExpiryMS: ins.Expiry})
	}
	slices.SortFunc(chain, func(a, b Contract) int {
		if c := compareInt64(a.ExpiryMS, b.ExpiryMS); c != 0 {
			return c
		}
		return strings.Compare(a.Symbol, b.Symbol)
	})
	if len(chain) == 0 {
		return nil, "", nil
	}
	symbols := make([]string, len(chain))
	for i, item := range chain {
		symbols[i] = item.Symbol
	}
	vols, err := deps.symbolVols(symbols, config.TopByAmount, "1d", 1, tMS, false)
	if err != nil || len(vols) == 0 {
		if err != nil && err.Code != core.ErrRunTime {
			return nil, "", err
		}
		return chain, chain[0].Symbol, nil
	}
	best := vols[0]
	for _, item := range vols[1:] {
		if item.Vol > best.Vol {
			best = item
		}
	}
	return chain, best.Symbol, nil
}

func compareInt64(a, b int64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

func uniqueStrings(items []string) []string {
	seen := make(map[string]bool, len(items))
	out := items[:0]
	for _, item := range items {
		if !seen[item] {
			seen[item] = true
			out = append(out, item)
		}
	}
	return out
}
