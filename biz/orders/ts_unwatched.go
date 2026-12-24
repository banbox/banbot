package orders

import (
	"fmt"
	"time"

	"github.com/banbox/banbot/internal/botstatus"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
)

// Software stops are watched against live quotes. A closed bar that arrives long after its close belongs to a time
// the process received nothing (venue or network outage): a stop crossed then, with the price back again, never
// fired. That is how software stops behave; what is owed to the owner is to say so.

// unwatchedLateMS is how long after its close a bar still counts as received in time.
const unwatchedLateMS = 3 * 60_000

// unwatchedSpan is the time and price range of the late bars of a symbol since its last bar in time.
type unwatchedSpan struct {
	fromMS, toMS int64
	low, high    float64
}

// stopsUnwatched takes one closed bar of a live robot and reports the open positions of its symbol whose stop the
// price crossed while nothing was watching.
func (m *TSOrderMgr) stopsUnwatched(orders []*ormo.InOutOrder, evt *orm.DataSeries, nowMS int64) {
	if evt == nil || evt.IsWarmUp || !evt.Closed || m.Config.Replay {
		return
	}
	symbol := evt.Symbol()
	if nowMS-evt.EndMS <= unwatchedLateMS {
		delete(m.unwatched, symbol)
		return
	}
	low, lerr := evt.FloatValue("low")
	high, herr := evt.FloatValue("high")
	if lerr != nil || herr != nil || low <= 0 || high <= 0 {
		return
	}
	span := m.unwatched[symbol]
	if span == nil {
		span = &unwatchedSpan{fromMS: evt.TimeMS, toMS: evt.EndMS, low: low, high: high}
		if m.unwatched == nil {
			m.unwatched = map[string]*unwatchedSpan{}
		}
		m.unwatched[symbol] = span
	}
	span.fromMS, span.toMS = min(span.fromMS, evt.TimeMS), max(span.toMS, evt.EndMS)
	span.low, span.high = min(span.low, low), max(span.high, high)
	for _, od := range orders {
		if od == nil || od.Symbol != symbol || od.RealEnterMS() >= span.toMS {
			continue
		}
		stop := od.GetStopLoss()
		if stop == nil || stop.ExitTrigger == nil || stop.Price <= 0 ||
			od.Short && span.high < stop.Price || !od.Short && span.low > stop.Price {
			continue
		}
		at := func(ms int64) string { return time.UnixMilli(ms).UTC().Format("2006-01-02 15:04 UTC") }
		botstatus.Set(botstatus.StopsUnwatched, symbol, fmt.Sprintf(
			"stops of %s were not watched from %s to %s; the price ranged %g to %g in that window and the stop at %g was crossed",
			symbol, at(span.fromMS), at(span.toMS), span.low, span.high, stop.Price))
	}
}
