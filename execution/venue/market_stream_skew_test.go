package venue

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// offsetDepth is a venue whose clock is skew away from the host clock: its books carry that clock and its time
// endpoint reports it.
type offsetDepth struct {
	*accountDepthExchange
	skew atomic.Int64 // ms
	down atomic.Bool  // the time endpoint fails
}

func (v *offsetDepth) now() int64 { return time.Now().UnixMilli() + v.skew.Load() }

func (v *offsetDepth) FetchOrderBook(symbol string, limit int, params map[string]any) (*banexg.OrderBook, *errs.Error) {
	book, err := v.accountDepthExchange.FetchOrderBook(symbol, limit, params)
	if err == nil && book != nil {
		copy := *book
		copy.TimeStamp = v.now()
		book = &copy
	}
	return book, err
}

func (v *offsetDepth) FetchServerTime(map[string]any) (int64, *errs.Error) {
	if v.down.Load() {
		return 0, errs.NewMsg(errs.CodeNetFail, "time endpoint down")
	}
	return v.now(), nil
}

// A host 6 s behind or ahead of the venue trades and protects a position, also when the offset moves while the
// position is open.
func TestMarketStreamToleratesAHostClockOffWithAPositionOpen(t *testing.T) {
	for name, skew := range map[string]int64{"venue ahead": 6000, "venue behind": -6000} {
		t.Run(name, func(t *testing.T) {
			robot, service := bootstrapService(t)
			ctx := context.Background()
			fundStrategies(t, service.AccountStore)
			if err := robot.RegisterRiskPolicy("v1", domainRisk()); err != nil {
				t.Fatal(err)
			}
			if err := robot.Reconcile("market-start", time.Now().UnixMilli()); err != nil {
				t.Fatal(err)
			}
			definition := ledger.PendingDefinition{Order: *pendingTestOrder(service.AccountStore, "a"), Instrument: ledgerInstrument(), Specs: []ledger.PositionProtection{{Kind: ledger.StopLossProtection, Level: intentPrice("95")}}}
			definition.Order.Entry.Conditions.Stop = intentPrice("105")
			definition.Order.Entry.Conditions.CreatedBar = 0
			saveTestPendingBook(t, service.AccountStore, []ledger.PendingDefinition{definition})
			exchange := &offsetDepth{accountDepthExchange: &accountDepthExchange{updates: make(chan *banexg.OrderBook, 4)}}
			exchange.skew.Store(skew)
			stream, err := StartBanexgMarketStream(ctx, service, exchange, []BanexgInstrument{{Symbol: "BTC/USDT:USDT", Instrument: ledgerInstrument()}}, 5*time.Second, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer stream.Close()
			robot.Release()
			observer := service.Borrow()
			defer observer.Release()
			waitSteps := func(steps int64) {
				t.Helper()
				deadline := time.Now().Add(15 * time.Second)
				for {
					snapshot, err := observer.Snapshot(ctx)
					if err != nil {
						t.Fatal(err)
					}
					var total int64
					for _, lot := range snapshot.Lots {
						total += lot.SignedSteps
					}
					if total == steps {
						return
					}
					if time.Now().After(deadline) {
						t.Fatalf("position %d, want %d; stream: %v", total, steps, stream.Err())
					}
					time.Sleep(20 * time.Millisecond)
				}
			}
			exchange.publish(110)
			waitSteps(10)
			exchange.skew.Store(skew + 3000) // the clocks move apart with the position open
			exchange.publish(90)
			waitSteps(0)
			if err := stream.Err(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestVenueClockSkewIsTransientAndBounded(t *testing.T) {
	ctx := context.Background()
	exchange := &offsetDepth{accountDepthExchange: &accountDepthExchange{updates: make(chan *banexg.OrderBook, 4)}}
	read := func(clock *venueClock) error {
		_, err := readAccountDepthQuote(ctx, exchange, clock, "BTC/USDT:USDT", time.Second)
		return err
	}
	// no measurement yet and a venue 6 s ahead: a clock error that the owner and the Hub take as transient
	exchange.skew.Store(6000)
	exchange.down.Store(true)
	err := read(&venueClock{})
	if !errors.Is(err, ErrClockSkew) || !account.TransientAccountReadError(err) || account.HubFailureCode(err) != errs.CodeNetFail {
		t.Fatalf("skew must be a transient data fault: %v", err)
	}
	// a host ahead without a measurement reads as stale, transient too
	exchange.skew.Store(-6000)
	if err := read(&venueClock{}); err == nil || !account.TransientAccountReadError(err) {
		t.Fatalf("stale: %v", err)
	}
	// a failed re-measurement keeps the last good offset
	exchange.down.Store(false)
	clock := &venueClock{}
	if err := read(clock); err != nil {
		t.Fatal(err)
	}
	exchange.down.Store(true)
	clock.at = clock.at.Add(-venueClockTTL)
	if err := read(clock); err != nil {
		t.Fatal(err)
	}
	// beyond the bound nothing is corrected
	exchange.down.Store(false)
	exchange.skew.Store(venueClockMaxOffsetMS + 5000)
	if err := read(&venueClock{}); !errors.Is(err, ErrClockSkew) {
		t.Fatalf("an unsyncable clock must be refused: %v", err)
	}
}
