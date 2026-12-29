package venue

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	storepkg "github.com/banbox/banbot/execution/store"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// refusingPaper is a paper venue that refuses every order for margin, as a venue does with an order sized
// 1/ContractSize times too large.
type refusingPaper struct{ *PaperAdapter }

func (refusingPaper) Submit(context.Context, ledger.OrderIntent, string) (ledger.SubmitReceipt, error) {
	return ledger.SubmitReceipt{Rejected: true, Reason: account.RejectVenueMargin}, nil
}

// unitVersions is one linear swap as described before and after the unit fix: the same ID, the old descriptor
// with the venue contract size on top of base units.
func unitVersions(t *testing.T) (old, current ledger.Instrument) {
	market := swapMarket(0.01, 0.1)
	market.Active = true
	current = swapInstrument(t, market)
	old = current
	old.ContractSize, old.Version = intentPrice("0.01"), "rule-old"
	return old, current
}

type unitAccount struct {
	t           *testing.T
	path, lease string
	funded      bool
}

func (u *unitAccount) open(instrument ledger.Instrument, declare, refuse bool) (*account.SharedAccountBorrow, func(), error) {
	t := u.t
	t.Helper()
	paper, err := NewPaperAdapter(intentPrice("1000"), intentPrice("0"), intentPrice("0"))
	if err != nil {
		t.Fatal(err)
	}
	opts := account.SharedExecutionOptions{Adapter: paper, AuthoritativeSnapshot: true, StorePath: u.path, SenderLeaseDir: u.lease}
	if refuse {
		opts.Adapter = refusingPaper{paper}
	}
	if declare {
		opts.Instruments = []ledger.Instrument{instrument}
	}
	registry := &account.AccountRegistry{}
	owner, err := registry.Acquire(testIntent(ledger.Buy).Account)
	if err != nil {
		t.Fatal(err)
	}
	service, err := account.NewSharedAccount(owner, opts)
	if err != nil {
		registry.Close()
		return nil, nil, err
	}
	borrow := service.Borrow()
	stop := func() { borrow.Release(); registry.Close(); service.Close() }
	if !u.funded {
		u.funded = true
		fundStrategies(t, service.AccountStore)
	}
	if err := errors.Join(borrow.Reconcile("ready", 0), borrow.RegisterRiskPolicy("v1", domainRisk())); err != nil {
		t.Fatal(err)
	}
	err = borrow.RegisterAccountQuotes([]ledger.Instrument{instrument}, func(_ context.Context, _ string, now int64) (ledger.VisibleQuote, error) {
		return ledger.VisibleQuote{Bid: intentPrice("100"), Ask: intentPrice("100"), AtMS: now, ReceivedMS: now, ValidUntilMS: 1000, Bar: now}, nil
	}, nil)
	if err != nil {
		stop()
		return nil, nil, err
	}
	return borrow, stop, nil
}

// A store of the old units holding only quantities that were never filled (a target left by a refused order, a
// pending entry) is refused: merged into the next rebalance or triggered, they would be sent 1/ContractSize
// times too large or block every pending tick. It is refused both when the account opens and when an instrument
// it was not opened with gets its quote.
func TestStoreWithUnsentOldUnitQuantitiesIsRefused(t *testing.T) {
	for name, seed := range map[string]func(*testing.T, *account.SharedAccountBorrow, ledger.Instrument){
		"target of a refused order": func(t *testing.T, b *account.SharedAccountBorrow, old ledger.Instrument) {
			request := strategyRequest("a", "p1", 10, account.StrategyTargetsPatch, ledger.ExecutableTarget{Lot: "old-lot", SignedSteps: 30})
			request.Requests[0].Instrument = old
			if err := b.RebalanceStrategy(request, 11); err != nil {
				t.Fatal(err)
			}
			if snapshot, err := b.Snapshot(context.Background()); err != nil || len(snapshot.Lots) != 0 || len(snapshot.Orders) != 0 {
				t.Fatal("fixture: nothing may be booked", snapshot.Lots, snapshot.Orders, err)
			}
		},
		"pending entry": func(t *testing.T, b *account.SharedAccountBorrow, old ledger.Instrument) {
			s := b.Service().AccountStore
			definition := ledger.PendingDefinition{Order: *pendingTestOrder(s, "a"), Instrument: old}
			definition.Order.Entry.Conditions.Stop = intentPrice("105")
			saveTestPendingBook(t, s, []ledger.PendingDefinition{definition})
		},
	} {
		t.Run(name, func(t *testing.T) {
			old, current := unitVersions(t)
			u := &unitAccount{t: t, path: filepath.Join(t.TempDir(), "execution.db"), lease: t.TempDir()}
			b, stop, err := u.open(old, true, true)
			if err != nil {
				t.Fatal(err)
			}
			seed(t, b, old)
			stop()
			for _, declare := range []bool{true, false} {
				_, stop, err = u.open(current, declare, false)
				if !errors.Is(err, storepkg.ErrContractSizeUnits) {
					if err == nil {
						stop()
					}
					t.Fatalf("instruments declared at open %v: %v", declare, err)
				}
			}
		})
	}
}

// Behind the startup refusal: an order or a descriptor of the old units never reaches the venue through the
// adapter of the current one.
func TestAdapterRefusesOrderOfOldUnits(t *testing.T) {
	old, current := unitVersions(t)
	_, _, exchange, _, config := banexgFixture(t)
	config.Instruments = []BanexgInstrument{{Symbol: "BTC/USDT:USDT", Instrument: current}}
	adapter, err := NewBanexgAdapter(context.Background(), exchange, config)
	if err != nil {
		t.Fatal(err)
	}
	exchange.create = func(_, _, _ string, amount, _ float64, _ map[string]any) (*banexg.Order, *errs.Error) {
		t.Fatal("sent", amount)
		return nil, nil
	}
	order := ledger.OrderIntent{ID: "x", Instrument: old, Side: ledger.Buy, Steps: 400,
		Observation: ledger.ExecutionObservation{Price: intentPrice("100"), AtMS: 10}, SubmitAtMS: 11}
	if _, err = adapter.Submit(context.Background(), order, "c1"); err == nil {
		t.Fatal("order of old units admitted")
	}
}
