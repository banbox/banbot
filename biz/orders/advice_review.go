package orders

import (
	"cmp"
	"context"
	"encoding/json"
	"slices"

	"github.com/banbox/banbot/orm/ormo"
)

// AdvicePosition is an open lot as a review of positions sees it: values only, nothing it could change an order with.
type AdvicePosition struct {
	OrderID    int64  // the ID strategies see
	HistoryKey string // of its row in the order history, see ormo.OdInfoArchiveKey

	Strategy, Symbol, TimeFrame, EnterTag string
	SID                                   int32
	Short                                 bool
	EntryMS                               int64
	HeldSteps, EnteredSteps               int64
	EntryPrice                            float64
	ExitQuote                             float64 // bid for a long, ask for a short; 0 = unknown
	StopPrice, TakeProfit                 float64 // 0 = none
	Trailing                              bool
}

// AdvicePositions lists the open lots, oldest entry first. It only reads: the lots are copied from memory under the
// manager lock, and the quotes are read after it is released, so it never holds up trading with input or output. It
// does not read the views strategies hold, whose info they may write at the same time.
func (m *TSOrderMgr) AdvicePositions(ctx context.Context) ([]AdvicePosition, error) {
	var out []AdvicePosition
	var instruments []string
	m.Mu.LockClean()
	for _, lot := range m.Journal.Lots {
		if lot == nil || lot.Terminal || lot.Entered <= lot.Exited {
			continue
		}
		r := lot.Record.Metadata
		var payload TimeSeriesEntryPayload
		instrument, known := m.Config.Bridge.Instruments[r.Symbol]
		if !known || json.Unmarshal(r.Payload, &payload) != nil {
			continue
		}
		req := payload.Request
		pending := m.Pending[hubLotKey(lot.Record.Strategy, lot.Record.Lot)].Order
		var ladder *TpLadder
		if plan := m.Journal.Plans[hubLotKey(lot.Record.Strategy, lot.Record.Lot)]; plan != nil {
			ladder = plan.Ladder
		}
		p := AdvicePosition{OrderID: r.OrderID, HistoryKey: timeSeriesArchiveKey(m.Config.Account, lot.Record.Strategy, lot.Record.Lot),
			Strategy: r.StrategyName, Symbol: r.Symbol, TimeFrame: r.TimeFrame, EnterTag: r.EnterTag, SID: payload.SID, Short: r.Short,
			EntryMS: lot.EntryMS, HeldSteps: lot.Entered - lot.Exited, EnteredSteps: lot.Entered,
			EntryPrice: viewAverage(instrument, lot.Entered, lot.EntryCost, lot.EntryExact).InexactFloat64(), Trailing: req.CallbackPct > 0}
		triggers := protectionInfo(&req, ladder, &pending)
		if stop := triggers[ormo.OdInfoStopLoss]; stop != nil {
			p.StopPrice = stop.Price
		}
		if profit := triggers[ormo.OdInfoTakeProfit]; profit != nil {
			p.TakeProfit = profit.Price
		}
		out = append(out, p)
		instruments = append(instruments, instrument.ID)
	}
	m.Mu.Unlock()
	for i := range out {
		quote, err := m.Config.Client.VisibleQuote(ctx, m.Config.Account, instruments[i])
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			continue // one instrument without a price does not hide the others
		}
		price := quote.Bid
		if out[i].Short {
			price = quote.Ask
		}
		out[i].ExitQuote = price.InexactFloat64()
	}
	slices.SortFunc(out, func(a, b AdvicePosition) int {
		return cmp.Or(cmp.Compare(a.EntryMS, b.EntryMS), cmp.Compare(a.OrderID, b.OrderID))
	})
	return out, nil
}
