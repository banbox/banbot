package entry

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	hubpkg "github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/execution/venue"
	faccount "github.com/banbox/banbot/factor/account"
	fcore "github.com/banbox/banbot/factor/core"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// scaleExchange is a broker of linear contracts settled in one currency whose reported precision the test changes,
// as a banexg upgrade does.
type scaleExchange struct {
	*inprocExchange
	code      string
	precision *int
	// bySymbol, when set, reports another precision for the currency of one market than of the next: two loads of
	// a venue whose precision was guessed from markets in map order
	bySymbol map[string]int
	last     *string
}

func (e scaleExchange) symbols() []string {
	return []string{"AAA/" + e.code + ":" + e.code, "BBB/" + e.code + ":" + e.code}
}

func (e scaleExchange) GetMarket(symbol string) (*banexg.Market, *errs.Error) {
	*e.last = symbol
	m, _ := (&mixedReplayExchange{}).GetMarket(symbol)
	m.ID, m.Quote, m.Settle = strings.NewReplacer("/", "", ":", "").Replace(symbol), e.code, e.code
	m.Base, _, _ = strings.Cut(symbol, "/")
	return m, nil
}

func (e scaleExchange) GetCurMarkets() banexg.MarketMap {
	out := banexg.MarketMap{}
	for _, symbol := range e.symbols() {
		out[symbol], _ = e.GetMarket(symbol)
	}
	return out
}

func (e scaleExchange) LoadMarkets(bool, map[string]any) (banexg.MarketMap, *errs.Error) {
	return e.GetCurMarkets(), nil
}

func (e scaleExchange) CurrencyByCode(code string) *banexg.Currency {
	precision := *e.precision
	if value, ok := e.bySymbol[*e.last]; ok {
		precision = value
	}
	return &banexg.Currency{Code: code, Precision: float64(precision), PrecMode: banexg.PrecModeDecimalPlace}
}

// scaleRun is one Hub account over scaleExchange; every start builds a fresh Hub binding over the same directory.
type scaleRun struct {
	t         *testing.T
	root      string
	exchange  scaleExchange
	key       ledger.AccountKey
	precision int
}

func newScaleRun(t *testing.T, code string, precision int) *scaleRun {
	root, err := os.MkdirTemp("", "banscale-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(root) })
	r := &scaleRun{t: t, root: root, precision: precision,
		key: ledger.AccountKey{VenueSessionIdentity: "binance/linear/dry_run", Account: "default", SettlementDomain: code}}
	r.exchange = scaleExchange{inprocExchange: newInprocExchange(), code: code, precision: &r.precision, bySymbol: map[string]int{}, last: new(string)}
	for _, symbol := range r.exchange.symbols() {
		r.exchange.prices[symbol] = 123.47
	}
	return r
}

func (r *scaleRun) newVenue() venueFactory {
	return func(string, map[string]interface{}) (banexg.Venue, *errs.Error) { return r.exchange, nil }
}

// unit is the descriptor a robot derives for symbol with the scales it was told.
func (r *scaleRun) unit(symbol string, scales store.MoneyScales) venue.BanexgInstrument {
	m, _ := r.exchange.GetMarket(symbol)
	instrument, err := venue.InstrumentFromBanexgMarket(symbol, m, r.exchange.CurrencyByCode(m.Settle), withScales(scales, profileRules("binance", "", "", nil)))
	if err != nil {
		r.t.Fatal(err)
	}
	return venue.BanexgInstrument{Symbol: symbol, Instrument: instrument}
}

func (r *scaleRun) scales() store.MoneyScales {
	scales, err := ledgerMoneyScales(context.Background(), hubLedgerPath(r.root, r.key))
	if err != nil {
		r.t.Fatal(err)
	}
	return scales
}

// start registers the robot's declaration on a fresh Hub.
func (r *scaleRun) start(units ...venue.BanexgInstrument) (hubpkg.HubAccountBinding, error) {
	d := dnum.RequireFromString
	c := HubAccountConfig{Exchange: "binance", Instruments: units, Capital: map[ledger.StrategyID]dnum.Dec{"s": d("5000")},
		PaperCash: d("10000"), PaperFee: d("0.000333333333333333"), PaperFunding: "explicit-zero",
		Risk: ledger.PortfolioRisk{MarginRate: d("0.1"), MaxAccountMargin: d("1000"), MaxVirtualGross: d("10000"), StrategyGrossLimits: map[ledger.StrategyID]dnum.Dec{"s": d("9000")}}}
	body, err := json.Marshal(c)
	if err != nil {
		r.t.Fatal(err)
	}
	factory := newHubAccountFactoryWith(r.root, filepath.Join(r.root, "leases"), true, true,
		func(string, map[string]interface{}) (banexg.Venue, *errs.Error) { return r.exchange, nil }, nil)
	return factory(context.Background(), hubpkg.HubAccountRegistration{Account: r.key, Env: "dry_run", Configuration: body})
}

// trade moves the strategy's lot of the instrument to steps and returns the account afterwards.
func (r *scaleRun) trade(binding hubpkg.HubAccountBinding, unit venue.BanexgInstrument, plan string, steps int64) ledger.AccountSnapshot {
	borrow := binding.Account.Borrow()
	defer borrow.Release()
	now := time.Now().UnixMilli()
	price := dnum.RequireFromString("123.47")
	quote := ledger.VisibleQuote{Bid: price, Ask: price, AtMS: now, ReceivedMS: now, ValidUntilMS: now + 60_000, Bar: now}
	if err := borrow.RebalanceStrategy(account.StrategyRebalance{Strategy: "s", PlanID: plan, DecisionMS: now, ExpiresMS: now + 60_000, Mode: account.StrategyTargetsPatch,
		Requests: []ledger.InstrumentRebalance{{Instrument: unit.Instrument, Quote: quote, Targets: []ledger.ExecutableTarget{{Strategy: "s", Lot: ledger.VirtualLotID("lot-" + unit.Symbol[:3]), SignedSteps: steps}}}}}, now); err != nil {
		r.t.Fatal(plan, err)
	}
	return r.snapshot(binding)
}

func (r *scaleRun) snapshot(binding hubpkg.HubAccountBinding) ledger.AccountSnapshot {
	borrow := binding.Account.Borrow()
	defer borrow.Release()
	snapshot, err := borrow.Snapshot(context.Background())
	if err != nil {
		r.t.Fatal(err)
	}
	return snapshot
}

// figures are every balance, position and PnL amount of a snapshot, exactly.
func figures(t *testing.T, s ledger.AccountSnapshot) string {
	t.Helper()
	body, err := json.Marshal(struct {
		Lots, Positions, External, Cash, Synthetic, Unassigned, PnL, Currencies any
	}{s.Lots, s.ActualPositions, s.ExternalPositions, s.AccountSettledCash, s.SyntheticStrategyCash, s.UnassignedCash, s.PnLReclassification, s.Currencies})
	if err != nil {
		t.Fatal(err)
	}
	return string(body)
}

// A ledger written when a currency had another precision keeps its money scale after the upgrade: the Hub starts,
// every figure is unchanged, a new instrument of the currency adopts the stored scale and robot and Hub agree.
func TestLedgerKeepsMoneyScaleWhenTheCurrencyPrecisionChanges(t *testing.T) {
	for _, code := range []string{"USDT", "BTC", "USD"} {
		for _, stored := range []int{0, 2, 6, 8, 16} {
			t.Run(fmt.Sprintf("%s/%d", code, stored), func(t *testing.T) {
				r := newScaleRun(t, code, stored)
				first, second := r.exchange.symbols()[0], r.exchange.symbols()[1]
				if !r.scales().Empty() {
					t.Fatal("a new account has no scales")
				}
				old := r.unit(first, r.scales())
				binding, err := r.start(old)
				if err != nil {
					t.Fatal(err)
				}
				r.trade(binding, old, "open", 700)
				before := r.trade(binding, old, "reduce", 300) // realises PnL and fees
				if len(before.Lots) == 0 || len(before.ActualPositions) == 0 {
					t.Fatal("nothing was traded", before)
				}
				if err := binding.Shutdown(); err != nil {
					t.Fatal(err)
				}

				r.precision = 8 // the upgrade
				scales := r.scales()
				if got := scales.Currencies()[code]; got != int32(stored) || scales.Mixed() != "" {
					t.Fatalf("stored scale = %d (%s), want %d", got, scales.Mixed(), stored)
				}
				if stored != 8 {
					// a robot that ignores the ledger is refused, never silently reinterpreted
					if b, err := r.start(r.unit(first, store.MoneyScales{})); err == nil {
						b.Shutdown()
						t.Fatal("the upgraded precision was accepted over the stored one")
					} else if !strings.Contains(err.Error(), "money_scale") {
						t.Fatal("refusal does not name the money scale", err)
					}
				}
				same, added := r.unit(first, scales), r.unit(second, scales)
				if same.Instrument.MoneyScale != int32(stored) || same.Instrument.Version != old.Instrument.Version {
					t.Fatalf("descriptor changed: %+v / %+v", old.Instrument, same.Instrument)
				}
				if added.Instrument.MoneyScale != int32(stored) {
					t.Fatalf("new instrument scale = %d, want %d", added.Instrument.MoneyScale, stored)
				}
				binding, err = r.start(same, added)
				if err != nil {
					t.Fatal(err)
				}
				defer binding.Shutdown()
				if after := r.snapshot(binding); figures(t, after) != figures(t, before) {
					t.Fatalf("figures changed:\n%s\n%s", figures(t, before), figures(t, after))
				}
				r.trade(binding, added, "new", 100)
				closed := r.trade(binding, same, "close", 0)
				for _, lot := range closed.Lots {
					if lot.Instrument.MoneyScale != int32(stored) {
						t.Fatal("lot scale changed", lot.Instrument.ID, lot.Instrument.MoneyScale)
					}
				}
			})
		}
	}
}

// A new ledger takes the current precision.
func TestNewLedgerUsesTheCurrentMoneyScale(t *testing.T) {
	r := newScaleRun(t, "USDT", 8)
	if unit := r.unit(r.exchange.symbols()[0], r.scales()); unit.Instrument.MoneyScale != 8 {
		t.Fatal(unit.Instrument.MoneyScale)
	}
}

// Instruments that were stored with different scales (a venue whose precision differed between two loads) each keep
// theirs, so no stored descriptor or amount is rewritten or rounded; instruments the ledger has not seen take the
// largest.
func TestLedgerWithMixedMoneyScalesResolvesDeterministically(t *testing.T) {
	r := newScaleRun(t, "USDT", 10)
	first, second := r.exchange.symbols()[0], r.exchange.symbols()[1]
	r.exchange.bySymbol[second] = 8
	a, b := r.unit(first, r.scales()), r.unit(second, r.scales())
	binding, err := r.start(a, b)
	if err != nil {
		t.Fatal(err)
	}
	r.trade(binding, a, "a", 700)
	before := r.trade(binding, b, "b", -500)
	if err := binding.Shutdown(); err != nil {
		t.Fatal(err)
	}
	clear(r.exchange.bySymbol)
	r.precision = 6
	scales := r.scales()
	if got := scales.Currencies()["USDT"]; got != 10 || !strings.Contains(scales.Mixed(), second+" keeps 8") {
		t.Fatal(got, scales.Mixed())
	}
	gotA, gotB := r.unit(first, scales), r.unit(second, scales)
	if !reflect.DeepEqual(gotA.Instrument.MoneyScale, a.Instrument.MoneyScale) || gotB.Instrument.MoneyScale != 8 || gotB.Instrument.Version != b.Instrument.Version {
		t.Fatal(gotA.Instrument.MoneyScale, gotB.Instrument.MoneyScale)
	}
	if m, ok := scales.Lookup("CCC/USDT:USDT", "USDT"); !ok || m != 10 {
		t.Fatal("new instrument takes the largest scale", m, ok)
	}
	binding, err = r.start(gotA, gotB)
	if err != nil {
		t.Fatal(err)
	}
	defer binding.Shutdown()
	if after := r.snapshot(binding); figures(t, after) != figures(t, before) {
		t.Fatalf("figures changed:\n%s\n%s", figures(t, before), figures(t, after))
	}
	r.trade(binding, gotB, "close-b", 0)
	r.trade(binding, gotA, "close-a", 0)
}

// A Hub robot derives its descriptors with the scales its Hub reports, so both sides build the same instrument.
func TestRobotPublicBindingDerivesWithTheHubScales(t *testing.T) {
	r := newScaleRun(t, "USDT", 16)
	symbol := r.exchange.symbols()[0]
	old := r.unit(symbol, r.scales())
	binding, err := r.start(old)
	if err != nil {
		t.Fatal(err)
	}
	r.trade(binding, old, "open", 100)
	if err := binding.Shutdown(); err != nil {
		t.Fatal(err)
	}
	r.precision = 8

	spec := config.NewSpecWithDirs(&config.Config{Env: "dry_run", Markets: config.SingleMarket("crypto", "binance", "linear"), Accounts: map[string]*config.AccountConfig{"default": {}}}, t.TempDir(), "")
	public, err := robotPublicSnapshot(spec)
	if err != nil {
		t.Fatal(err)
	}
	markets := fakeAccountMarkets(r.exchange, "linear", "default")
	session, venueErr := resolveAccountVenue(spec.View(), markets, "default")
	if venueErr != nil {
		t.Fatal(venueErr)
	}
	c := runner.Config{
		AccountConfig: runner.AccountConfig{AccountID: "default", Execution: faccount.ExecutionConfig{Instruments: map[int32]ledger.Instrument{1: {ID: old.Instrument.ID}}}},
		InputConfig:   runner.InputConfig{Snapshot: fcore.SnapshotSpec{SIDMap: map[int32]string{1: symbol}}},
	}
	c.Manifest.Currency = "USDT"
	asked := ledger.AccountKey{}
	got, err := robotPublicBinding(context.Background(), session, markets, public, &c, func(_ context.Context, key ledger.AccountKey) (store.MoneyScales, error) {
		asked = key
		return r.scales(), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if asked != got.Account || got.scales == nil || c.Execution.Instruments[1].MoneyScale != 16 || got.units[0].Unit.Instrument.MoneyScale != 16 {
		t.Fatalf("robot did not adopt the ledger's scale: %+v %+v %+v", asked, got.Account, c.Execution.Instruments[1])
	}
}

// The two ways a declared money_scale is used start the robot (doc/upgrading.md): a full declaration that agrees with
// the ledger but not with today's venue precision, and a bare {id, money_scale} for a Hub whose credentialed venue
// states a finer precision than the robot reads publicly.
func TestRobotDeclaredMoneyScaleStarts(t *testing.T) {
	bind := func(r *scaleRun, declared ledger.Instrument, scales ledgerScaleSource) (FactorLiveBinding, error) {
		spec := config.NewSpecWithDirs(&config.Config{Env: "dry_run", Markets: config.SingleMarket("crypto", "binance", "linear"), Accounts: map[string]*config.AccountConfig{"default": {}}}, r.t.TempDir(), "")
		public, err := robotPublicSnapshot(spec)
		if err != nil {
			r.t.Fatal(err)
		}
		markets := fakeAccountMarkets(r.exchange, "linear", "default")
		session, venueErr := resolveAccountVenue(spec.View(), markets, "default")
		if venueErr != nil {
			r.t.Fatal(venueErr)
		}
		c := runner.Config{
			AccountConfig: runner.AccountConfig{AccountID: "default", Execution: faccount.ExecutionConfig{Instruments: map[int32]ledger.Instrument{1: declared}}},
			InputConfig:   runner.InputConfig{Snapshot: fcore.SnapshotSpec{SIDMap: map[int32]string{1: r.exchange.symbols()[0]}}},
		}
		c.Manifest.Currency = "USDT"
		return robotPublicBinding(context.Background(), session, markets, public, &c, scales)
	}
	t.Run("full declaration of an existing ledger", func(t *testing.T) {
		r := newScaleRun(t, "USDT", 16)
		old := r.unit(r.exchange.symbols()[0], r.scales())
		binding, err := r.start(old)
		if err != nil {
			t.Fatal(err)
		}
		r.trade(binding, old, "open", 100)
		if err := binding.Shutdown(); err != nil {
			t.Fatal(err)
		}
		scales := func(context.Context, ledger.AccountKey) (store.MoneyScales, error) { return r.scales(), nil }
		bare, err := bind(r, ledger.Instrument{ID: old.Instrument.ID}, scales)
		if err != nil {
			t.Fatal(err)
		}
		full := bare.units[0].Unit.Instrument // what the robot's configuration declares
		r.precision = 8
		got, err := bind(r, full, scales)
		if err != nil || len(got.units) != 1 || got.units[0].Unit.Instrument.MoneyScale != 16 {
			t.Fatalf("%v %+v", err, got.units)
		}
	})
	t.Run("new ledger with a finer credentialed precision", func(t *testing.T) {
		r := newScaleRun(t, "USDT", 8)
		none := func(context.Context, ledger.AccountKey) (store.MoneyScales, error) { return store.MoneyScales{}, nil }
		id := r.unit(r.exchange.symbols()[0], store.MoneyScales{}).Instrument.ID
		start := func(declared ledger.Instrument) error {
			r.precision = 8 // the robot's public read
			got, err := bind(r, declared, none)
			if err != nil {
				return err
			}
			r.precision = 10 // the Hub's credentialed read
			binding, err := r.start(got.units[0].Unit)
			if err == nil {
				err = binding.Shutdown()
			}
			return err
		}
		if err := start(ledger.Instrument{ID: id}); err == nil || !strings.Contains(err.Error(), "money_scale") {
			t.Fatalf("want the money_scale refusal, got %v", err)
		}
		if err := start(ledger.Instrument{ID: id, MoneyScale: 10}); err != nil {
			t.Fatalf("the documented remedy does not work: %v", err)
		}
	})
}
