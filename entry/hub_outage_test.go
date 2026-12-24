package entry

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/execution/venue"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// outageExchange is the fake broker whose depth and ticker reads fail while down is set, the way a venue's REST
// endpoint drops connections.
type outageExchange struct {
	guardExchange
	down  atomic.Bool
	fails atomic.Int64
}

func (e *outageExchange) eof() *errs.Error {
	e.fails.Add(1)
	return errs.NewMsg(errs.CodeNetFail, "Get \"https://fapi/depth\": unexpected EOF")
}

func (e *outageExchange) FetchOrderBook(symbol string, limit int, params map[string]interface{}) (*banexg.OrderBook, *errs.Error) {
	if e.down.Load() {
		return nil, e.eof()
	}
	return e.guardExchange.FetchOrderBook(symbol, limit, params)
}

func (e *outageExchange) FetchTicker(symbol string, params map[string]interface{}) (*banexg.Ticker, *errs.Error) {
	if e.down.Load() {
		return nil, e.eof()
	}
	return e.guardExchange.FetchTicker(symbol, params)
}

func (e *outageExchange) FetchTickers(symbols []string, params map[string]interface{}) ([]*banexg.Ticker, *errs.Error) {
	if e.down.Load() {
		return nil, e.eof()
	}
	return e.guardExchange.FetchTickers(symbols, params)
}

// A position is open when the venue's depth and ticker reads fail for a while: the run stays up, takes no new entry
// on stale data, and the stop the price crossed during the outage executes once the venue answers again.
func TestRunRidesOutMarketDataOutageWithOpenPosition(t *testing.T) {
	var broker *outageExchange
	runGuard(t, venue.PaperFaults{}, func(r *guardRun) {
		broker = &outageExchange{guardExchange: r.broker}
		r.byName = map[string]banexg.Venue{"binance": broker}
	}, "ctx.state.n === 3", func(r *guardRun, wait func(string, time.Duration)) {
		wait("submitted", 40*time.Second)
		r.waitHeld(true, 20*time.Second)
		time.Sleep(3 * time.Second)
		held := r.held()
		broker.down.Store(true)
		r.broker.setPrice(guardSymbol, 90)
		// long enough for the held quote to expire
		time.Sleep(25 * time.Second)
		if got := r.held(); got != held {
			t.Fatalf("held %v during the outage, want the position unchanged at %v; journal:\n%s", got, held, r.journal())
		}
		if broker.fails.Load() < 5 {
			t.Fatalf("only %d failed reads: the fault did not reach the run", broker.fails.Load())
		}
		// the robot itself still answers: a new entry is refused, not sent on stale data and not an error
		deps := r.deps.Load()
		ins := deps.Symbols.BySID(deps.SymbolSid(guardSymbol))
		od, err := biz.GetOdMgr(deps.Trading, "default").EnterOrder(ins, "1m",
			&strat.EnterReq{CommandID: "during-outage", StratName: r.strategy, Tag: "stale", LegalCost: 100})
		if od != nil || err != nil {
			t.Fatalf("entry during the outage: order %v, error %v; want it refused", od, err)
		}
		time.Sleep(2 * time.Second)
		if got := r.held(); got != held {
			t.Fatalf("held %v after an entry during the outage, want %v", got, held)
		}
		broker.down.Store(false)
		r.waitHeld(false, 40*time.Second)
		time.Sleep(2 * time.Second)
		wait("submitted", time.Second) // the run has not ended
	})
}
