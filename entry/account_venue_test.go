package entry

import (
	"encoding/json"
	"errors"
	"maps"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/execution/venue"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/market/rule/profile"
	"github.com/banbox/banexg/errs"
)

func twoBrokerAccounts(cfg *config.Config) {
	delete(cfg.Markets, "crypto_usdc")
	cfg.Accounts = map[string]*config.AccountConfig{"perp": {Venue: "fxc"}, "stock": {Venue: "fxbrk"}}
}

// Two markets of one runtime trade on two brokers: every account is bound to the session of its own broker
// (accounts.<name>.venue), the data venue of a market need not be its broker, and each account registers the
// instruments of its own markets while the others are refused per instrument with the typed error.
func TestAccountsOfOneRuntimeRouteToTheirOwnBrokers(t *testing.T) {
	f := newEntryMarketsFixture(t, core.RunEnvDryRun, twoBrokerAccounts)
	markets, err := f.session.ensureVenues(f.snapshot, core.RunModeLive)
	if err != nil {
		t.Fatal(err)
	}
	if got := len(markets.TradeVenues()); got != 2 {
		t.Fatalf("trading venue sessions = %d, want 2", got)
	}
	perp, err := f.session.accountVenue(f.cfg, "perp")
	if err != nil {
		t.Fatal(err)
	}
	stock, err := f.session.accountVenue(f.cfg, "stock")
	if err != nil {
		t.Fatal(err)
	}
	if exgvenue.Underlying(perp.Exchange) != any(f.crypto) || perp.Identity(f.cfg.Env) != "fxc/linear/dry_run" {
		t.Fatalf("perp account venue = %s", perp.Identity(f.cfg.Env))
	}
	if exgvenue.Underlying(stock.Exchange) != any(f.brk) || stock.Identity(f.cfg.Env) != "fxbrk/dry_run" {
		t.Fatalf("stock account venue = %s", stock.Identity(f.cfg.Env))
	}
	// data venue != broker
	if own := stock.Markets[0]; own.DataVenueID() != "fxfeed" || own.TradeVenueID() != "fxbrk" || exgvenue.Underlying(own.DataExchange()) != any(f.feed) {
		t.Fatalf("stock market data/broker = %s/%s", own.DataVenueID(), own.TradeVenueID())
	}
	// each account's runtime keeps every market for its data and trades only its own
	view := f.session.accountMarkets(perp)
	if view.Len() != 2 || !view.Get("crypto").TradedBy("perp") || view.Get("us_stock").TradedBy("perp") || markets.Get("us_stock").TradedBy("perp") {
		t.Fatal("the perp account's market view does not separate traded and data-only markets")
	}
	// an account that names no broker while the markets trade on two is a configuration error
	if _, err := f.session.accountVenue(f.cfg, "unbound"); err == nil || err.Code != core.ErrBadConfig || !strings.Contains(err.Message(), "accounts.unbound.venue") {
		t.Fatalf("unbound account: %v", err)
	}

	sids := map[int32]string{1: f.usdtPerp, 2: f.brkShared, 3: f.feedOnly}
	declared := map[int32]ledger.Instrument{1: {ID: f.usdtPerp}, 2: {ID: f.brkShared}, 3: {ID: f.feedOnly}}
	units, refused, unitErr := accountUnits(perp, markets, declared, sids, "")
	if unitErr != nil {
		t.Fatal(unitErr)
	}
	if len(units) != 1 || units[0].Unit.Symbol != f.usdtPerp || units[0].Unit.Instrument.Valuation != ledger.ValuationLinearPerpetual || !units[0].Unit.Instrument.RuleBound() {
		t.Fatalf("perp account units = %+v", units)
	}
	for _, symbol := range []string{f.brkShared, f.feedOnly} {
		var typed *errs.Error
		if !errors.As(refused[symbol], &typed) || typed.Code != errs.CodeNotSupport {
			t.Fatalf("perp account must refuse %s with the typed not-supported error: %v", symbol, refused[symbol])
		}
	}
	if msg := refused[f.brkShared].Error(); !strings.Contains(msg, "us_stock") || !strings.Contains(msg, "fxbrk") {
		t.Fatalf("refusal does not name the owning market and broker: %s", msg)
	}

	// a cash share (not a linear perpetual) is registered from the broker's metadata and the market's profile
	units, refused, unitErr = accountUnits(stock, markets, declared, sids, "")
	if unitErr != nil {
		t.Fatal(unitErr)
	}
	if len(units) != 1 || units[0].Unit.Symbol != f.brkShared || !units[0].Unit.Instrument.IsSpot() || units[0].Unit.Instrument.SettlementCurrency != "USD" || units[0].Market.Label != "us_stock" {
		t.Fatalf("stock account units = %+v", units)
	}
	if !units[0].Unit.Instrument.RuleBound() || units[0].Unit.Instrument.Rules == nil {
		t.Fatal("the share was not derived from the market's rule profile")
	}
	if refused[f.usdtPerp] == nil || refused[f.feedOnly] == nil {
		t.Fatalf("stock account refusals = %v", refused)
	}
	if domain, domainErr := settlementDomain(units, f.cfg.BaseCurrency); domainErr != nil || domain != "USD" {
		t.Fatalf("stock account settlement currency = %q %v", domain, domainErr)
	}
}

// A market without a broker is data only: the other market starts and trades, and an instrument of the data-only
// market is refused with the typed not-supported error when the account resolves it, not at start-up.
func TestDataOnlyMarketIsRefusedPerInstrument(t *testing.T) {
	f := newEntryMarketsFixture(t, core.RunEnvDryRun, func(cfg *config.Config) {
		delete(cfg.Markets, "crypto_usdc")
		cfg.Markets["us_stock"].Broker = ""
	})
	markets, err := f.session.ensureVenues(f.snapshot, core.RunModeLive)
	if err != nil {
		t.Fatalf("a data-only market blocked the start of the trading one: %v", err)
	}
	if markets.Get("us_stock").CanTrade() {
		t.Fatal("us_stock has no broker")
	}
	venue, err := f.session.accountVenue(f.cfg, "default")
	if err != nil || venue.VenueID != "fxc" {
		t.Fatalf("the only broker was not chosen: %v", err)
	}
	sids := map[int32]string{1: f.usdtPerp, 2: f.feedOnly}
	units, refused, unitErr := accountUnits(venue, markets, map[int32]ledger.Instrument{1: {ID: f.usdtPerp}, 2: {ID: f.feedOnly}}, sids, "USDT")
	if unitErr != nil || len(units) != 1 || units[0].Unit.Symbol != f.usdtPerp {
		t.Fatalf("units = %+v, %v", units, unitErr)
	}
	var typed *errs.Error
	if !errors.As(refused[f.feedOnly], &typed) || typed.Code != errs.CodeNotSupport || !strings.Contains(typed.Message(), "has no broker") {
		t.Fatalf("data-only instrument refusal = %v", refused[f.feedOnly])
	}
}

// Hub account registration accepts every valuation the ledger carries (a cash share, a dated future, an inverse
// contract) and refuses, per instrument and by type, what it cannot carry live.
func TestHubAccountRegistrationAcceptsNonLinearInstruments(t *testing.T) {
	d := dnum.RequireFromString
	unit := func(id, valuation, currency string) venue.BanexgInstrument {
		return venue.BanexgInstrument{Symbol: id, Instrument: ledger.Instrument{ID: id, Version: "v1", Valuation: valuation, SettlementCurrency: currency, QuantityStep: d("1"), PriceTick: d("0.01"), ContractSize: d("1"), MoneyScale: 2}}
	}
	request := func(identity, domain string, units ...venue.BanexgInstrument) hub.HubAccountRegistration {
		c := HubAccountConfig{Exchange: "fxbrk", Instruments: units, Capital: map[ledger.StrategyID]dnum.Dec{"s": d("100")}, PaperCash: d("1000"),
			Markets: map[string]HubInstrumentMarket{units[0].Symbol: {Profile: "us_stock", DataVenue: "fxfeed"}},
			Risk:    ledger.PortfolioRisk{MarginRate: d("1"), MaxAccountMargin: d("100"), MaxVirtualGross: d("1000"), StrategyGrossLimits: map[ledger.StrategyID]dnum.Dec{"s": d("500")}}}
		body, _ := json.Marshal(c)
		return hub.HubAccountRegistration{Account: ledger.AccountKey{VenueSessionIdentity: identity, Account: "default", SettlementDomain: domain}, Env: core.RunEnvDryRun, Configuration: body}
	}
	future := unit("IF2606", ledger.ValuationLinearFuture, "USD")
	future.Instrument.ExpiryMS = 1781000000000
	decoded, err := decodeHubAccountConfig(request("fxbrk/dry_run", "USD", unit("AAPL", ledger.ValuationSpot, "USD"), future, unit("BTCUSD", ledger.ValuationInversePerpetual, "USD")))
	if err != nil {
		t.Fatalf("non-linear instruments were refused: %v", err)
	}
	if len(decoded.Instruments) != 3 || decoded.Markets["AAPL"].DataVenue != "fxfeed" {
		t.Fatalf("decoded registration = %+v", decoded)
	}
	// the session's market type is part of the identity and must agree with the venue and environment
	for identity, ok := range map[string]bool{"fxbrk/dry_run": true, "fxbrk/spot/dry_run": true, "fxbrk/prod": false, "other/dry_run": false, "fxbrk/a/b/dry_run": false} {
		_, err := decodeHubAccountConfig(request(identity, "USD", unit("AAPL", ledger.ValuationSpot, "USD")))
		if (err == nil) != ok {
			t.Fatalf("identity %q: %v", identity, err)
		}
	}
	var unsupported *ledger.UnsupportedError
	// an instrument settled in another currency than the account's
	if _, err := decodeHubAccountConfig(request("fxbrk/dry_run", "USD", unit("0700", ledger.ValuationSpot, "HKD"))); !errors.As(err, &unsupported) || unsupported.Instrument != "0700" {
		t.Fatalf("foreign settlement currency: %v", err)
	}
	option := unit("AAPL-C", ledger.ValuationCashOption, "USD")
	option.Instrument.Option = &ledger.EuropeanOption{UnderlyingID: "AAPL", Right: "call", Strike: d("100"), ExpiryMS: 1781000000000, UnderlyingStressMax: d("1000")}
	// a single-leg option is carried by the account store on a simulated and on a real venue session alike
	if decoded, err := decodeHubAccountConfig(request("fxbrk/dry_run", "USD", option)); err != nil || len(decoded.Instruments) != 1 {
		t.Fatalf("dry-run option: %+v, %v", decoded, err)
	}
	for _, paper := range []bool{false, true} {
		if err := ledgerSupports(option.Instrument, nil, "USD", paper); err != nil {
			t.Fatalf("option (paper=%v): %v", paper, err)
		}
	}
	// leverage is a property of margined instruments only
	levered := unit("AAPL", ledger.ValuationSpot, "USD")
	levered.Leverage = 2
	if _, err := decodeHubAccountConfig(request("fxbrk/dry_run", "USD", levered)); err == nil {
		t.Fatal("leverage on a cash instrument was accepted")
	}
}

// The Hub/execution path resolves an instrument's rules with the precedence of the catalog: the market's
// `rules` class patch, then the symbol patch; and the patch reaches a host that re-derives the instrument
// (HubInstrumentMarket.Override).
func TestAccountUnitsApplyMarketRuleOverrides(t *testing.T) {
	f := newEntryMarketsFixture(t, core.RunEnvDryRun, twoBrokerAccounts)
	markets, venueErr := f.session.ensureVenues(f.snapshot, core.RunModeLive)
	if venueErr != nil {
		t.Fatal(venueErr)
	}
	var err error
	stock, aerr := f.session.accountVenue(f.cfg, "stock")
	if aerr != nil {
		t.Fatal(aerr)
	}
	sids := map[int32]string{2: f.brkShared}
	declared := map[int32]ledger.Instrument{2: {ID: f.brkShared}}
	base, _, err := accountUnits(stock, markets, declared, sids, "")
	if err != nil || len(base) != 1 {
		t.Fatalf("base units: %v %v", base, err)
	}
	baseLot := base[0].Unit.Instrument.Rules.Sizing().Lot
	patch := func(text string) *rule.Patch {
		p, perr := profile.ParsePatch([]byte(text))
		if perr != nil {
			t.Fatal(perr)
		}
		return p
	}
	market := markets.Get("us_stock")
	market.SetRulePatches(patch("{sizing: {lot: 37, qty_step: 1}}"), nil)
	units, _, err := accountUnits(stock, markets, declared, sids, "")
	if err != nil || len(units) != 1 {
		t.Fatalf("class units: %v %v", units, err)
	}
	if got := units[0].Unit.Instrument.Rules.Sizing().Lot; got != 37 || got == baseLot {
		t.Fatalf("class override lot = %v (base %v), want 37", got, baseLot)
	}
	// the symbol patch wins over the class patch
	market.SetRulePatches(patch("{sizing: {lot: 37, qty_step: 1}}"), map[string]*rule.Patch{units[0].Symbol.Symbol: patch("{sizing: {lot: 5, qty_step: 1}}")})
	units, _, err = accountUnits(stock, markets, declared, sids, "")
	if err != nil || len(units) != 1 || units[0].Unit.Instrument.Rules.Sizing().Lot != 5 {
		t.Fatalf("symbol override: %v %v", units, err)
	}
	// the host receives the merged patch and re-derives the same rule version
	override := marketRuleOverride(market, units[0].Symbol, nil)
	if override == nil || !strings.Contains(override.String(), "lot: 5") {
		t.Fatalf("override = %q", override.String())
	}
	back, err := HubInstrumentMarket{Override: override.String()}.override()
	if err != nil || back == nil || back.String() != override.String() {
		t.Fatalf("override round trip: %v %v", back, err)
	}
}

// A short pair name (`BTC` in a linear market quoted in USDT) registers the symbol the venue gives it, as `pairs`
// resolve in a backtest; a name also written in full is registered once.
func TestShortPairNamesResolveAgainstTheAccountMarkets(t *testing.T) {
	f := newEntryMarketsFixture(t, core.RunEnvDryRun, twoBrokerAccounts)
	markets, err := f.session.ensureVenues(f.snapshot, core.RunModeLive)
	if err != nil {
		t.Fatal(err)
	}
	perp, err := f.session.accountVenue(f.cfg, "perp")
	if err != nil {
		t.Fatal(err)
	}
	base, _, _, _ := core.SplitSymbol(f.usdtPerp)
	for name, tc := range map[string]struct {
		sids map[int32]string
		want map[int32]string
	}{
		"short":      {map[int32]string{-1: base}, map[int32]string{-1: f.usdtPerp}},
		"both":       {map[int32]string{-1: base, -2: f.usdtPerp}, map[int32]string{-2: f.usdtPerp}},
		"not listed": {map[int32]string{-1: "ZZZ"}, map[int32]string{-1: "ZZZ"}},
	} {
		t.Run(name, func(t *testing.T) {
			c := &runner.Config{}
			c.Snapshot.SIDMap = maps.Clone(tc.sids)
			c.Execution.Instruments = map[int32]ledger.Instrument{}
			for sid, symbol := range tc.sids {
				c.Execution.Instruments[sid] = ledger.Instrument{ID: symbol}
			}
			if _, _, _, err := bindingUnits(perp, markets, c, f.cfg, store.MoneyScales{}); err != nil && name != "not listed" {
				t.Fatal(err)
			}
			if name == "not listed" {
				return
			}
			if !maps.Equal(c.Snapshot.SIDMap, tc.want) || len(c.Execution.Instruments) != 1 {
				t.Fatalf("sids = %v, instruments = %v, want %v", c.Snapshot.SIDMap, c.Execution.Instruments, tc.want)
			}
			for sid, unit := range c.Execution.Instruments {
				if unit.ID != f.usdtPerp || unit.Valuation != ledger.ValuationLinearPerpetual || tc.want[sid] != f.usdtPerp {
					t.Fatalf("unit = %+v", unit)
				}
			}
		})
	}
	if got := registeredNamed([]venue.BanexgInstrument{{Symbol: f.usdtPerp}, {Symbol: "ETH/USDT:USDT"}}, map[string]venue.BanexgInstrument{}, base); len(got) != 1 || got[0].Symbol != f.usdtPerp {
		t.Fatalf("registered instruments of %s = %v", base, got)
	}
}
