package orders

import (
	"encoding/json"
	"fmt"
	"math"
	"strings"

	"github.com/banbox/banbot/execution/ledger"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/orm/ormo"
	"go.uber.org/zap"
)

type hubInfoWrite struct {
	Val     any
	Deleted bool
}

// hubSystemInfoKey reports whether an order info key is written by the projection or the order engine itself;
// a strategy value never replaces it.
func hubSystemInfoKey(key string) bool {
	switch key {
	case "exit_tags",
		ormo.OdInfoArchiveKey, ormo.OdInfoLegalCost, ormo.OdInfoStopAfter, ormo.OdInfoStopBars, ormo.OdInfoStopLoss,
		ormo.OdInfoCallbackPct, ormo.OdInfoActivePrice, ormo.OdInfoTrailingBest, ormo.OdInfoTrailingID,
		ormo.OdInfoLocalTrailing, ormo.OdInfoTakeProfit, ormo.OdInfoTakeProfits, ormo.OdInfoOCOGroup,
		ormo.OdInfoLocalStopLoss, ormo.OdInfoLocalTakeProfit, ormo.OdInfoClientID, ormo.OdInfoRetry, ormo.OdInfoSLTP:
		return true
	}
	return strings.HasPrefix(key, "shared_")
}

// infoHook returns the SetInfo observer installed on every view of one order.
// It runs on the strategy's goroutine and only takes infoMu (never m.mu), so it
// is safe inside callbacks and while the manager is busy. Values that cannot be
// journaled are skipped with a single warning.
func (m *TSOrderMgr) infoHook(orderID int64) func(*ormo.InOutOrder, string, interface{}) {
	return func(od *ormo.InOutOrder, key string, val interface{}) {
		if hubSystemInfoKey(key) {
			return
		}
		write := hubInfoWrite{Deleted: val == nil}
		if val != nil {
			body, err := json.Marshal(val)
			if err != nil {
				m.infoMu.Lock()
				first := !m.infoWarned[key]
				if m.infoWarned == nil {
					m.infoWarned = map[string]bool{}
				}
				m.infoWarned[key] = true
				m.infoMu.Unlock()
				if first {
					m.Deps.Logger().Warn("hub order Info value is not JSON-serialisable; it is kept on this object only and lost at the next view refresh",
						zap.Int64("order_id", orderID), zap.String("key", key), zap.Error(err))
				}
				return
			}
			var copied any
			if json.Unmarshal(body, &copied) != nil {
				return
			}
			// The journal keeps the JSON form: that is what a restart restores,
			// so a live view and a restored one agree.
			write.Val = copied
		}
		m.infoMu.Lock()
		if m.infoStage == nil {
			m.infoStage = map[int64]map[string]hubInfoWrite{}
		}
		if m.infoStage[orderID] == nil {
			m.infoStage[orderID] = map[string]hubInfoWrite{}
		}
		m.infoStage[orderID][key] = write
		m.infoMu.Unlock()
	}
}

// drainStratInfoLocked moves staged strategy writes into the lot (journaled by
// the next saveLocked).
func (m *TSOrderMgr) drainStratInfoLocked(lot *HubProjectedLot, orderID int64, source map[string]any) {
	m.infoMu.Lock()
	staged := m.infoStage[orderID]
	delete(m.infoStage, orderID)
	m.infoMu.Unlock()
	if len(staged) > 0 {
		m.markDirtyLocked()
	}
	for key, w := range staged {
		if w.Deleted {
			if _, inSource := source[key]; inSource {
				if lot.StratInfo == nil {
					lot.StratInfo = map[string]any{}
				}
				lot.StratInfo[key] = nil // tombstone hides the entry-request value
			} else {
				delete(lot.StratInfo, key)
			}
			continue
		}
		if lot.StratInfo == nil {
			lot.StratInfo = map[string]any{}
		}
		lot.StratInfo[key] = w.Val
	}
}

// overlayStratInfo applies the journaled strategy keys to a rebuilt view.
func overlayStratInfo(od *ormo.InOutOrder, lot *HubProjectedLot) {
	for key, val := range lot.StratInfo {
		if hubSystemInfoKey(key) {
			continue
		}
		if val == nil {
			delete(od.Info, key)
			continue
		}
		od.Info[key] = cloneJSONValue(val)
	}
}

func cloneJSONValue(v any) any {
	switch t := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(t))
		for k, e := range t {
			out[k] = cloneJSONValue(e)
		}
		return out
	case []any:
		out := make([]any, len(t))
		for i, e := range t {
			out[i] = cloneJSONValue(e)
		}
		return out
	}
	return v
}

// markPriceLocked is the latest price this manager has for a symbol: the last
// bar it was driven with, else the runtime's last bar price. 0 means unknown.
// symbolSidLocked resolves a symbol's sid once: the catalog is fixed while the manager runs, and an unknown
// symbol (sid 0) would otherwise build a lookup error on every view.
func (m *TSOrderMgr) symbolSidLocked(symbol string) int32 {
	if sid, ok := m.sids[symbol]; ok {
		return sid
	}
	if m.sids == nil {
		m.sids = map[string]int32{}
	}
	sid := m.Deps.SymbolSid(symbol)
	m.sids[symbol] = sid
	return sid
}

func (m *TSOrderMgr) markPriceLocked(symbol string) float64 {
	if p := m.marks[symbol]; p > 0 {
		return p
	}
	if m.Deps.Market != nil && m.Deps.Market.Prices != nil {
		if p := m.Deps.Market.Prices.GetLastBarPriceAt(m.symbolSidLocked(symbol)); p > 0 {
			return p
		}
	}
	return 0
}

// applyProfitsLocked gives a view the profit fields a backtest order carries.
// ormo.InOutOrder.UpdateProfits cannot be used as is: it values the full
// Enter.Filled at the mark and ignores what a partial exit already realized.
//   - open (also partially exited): realized + funding + unrealized on the
//     remaining quantity - fees, at the mark price; unchanged (realized only)
//     while no price is known.
//   - fully exited: the ledger result (realized + funding - fees).
//
// ProfitRate is Profit / (Enter.Average * Enter.Filled) like the archive row.
// MaxPftRate / MaxDrawDown are running extremes kept on the lot, updated with
// UpdateProfits' own rules.
func (m *TSOrderMgr) applyProfitsLocked(lot *HubProjectedLot, od *ormo.InOutOrder, instrument ledger.Instrument) {
	od.MaxPftRate, od.MaxDrawDown = lot.MaxPftRate, lot.MaxDrawDown
	if lot.Entered <= 0 || od.Status == ormo.InOutStatusDelete || od.Enter == nil || od.Enter.Average <= 0 || od.Enter.Filled <= 0 {
		return
	}
	if od.Status != ormo.InOutStatusFullExit {
		mark := m.markPriceLocked(od.Symbol)
		if mark <= 0 {
			return
		}
		held := dnum.NewFromInt(lot.Entered - lot.Exited).Mul(instrument.QuantityStep).Mul(instrument.ContractSize)
		unrealized := held.Mul(dnum.NewFromFloat(mark).Sub(dnum.NewFromFloat(od.Enter.Average)))
		if instrument.IsInverse() {
			// long profit in the base coin: what the position cost there less what it is worth at the mark
			basis := lot.EntryCost.Mul(dnum.NewFromInt(lot.Entered - lot.Exited)).Div(dnum.NewFromInt(lot.Entered))
			unrealized = basis.Sub(instrument.Notional(lot.Entered-lot.Exited, dnum.NewFromFloat(mark)))
		}
		if od.Short {
			unrealized = unrealized.Neg()
		}
		od.Profit = lot.Realized.Add(lot.Funding).Add(unrealized).Sub(lot.Fees).InexactFloat64()
	}
	enterValue := od.Enter.Average * od.Enter.Filled
	if instrument.IsInverse() {
		enterValue = lot.EntryCost.InexactFloat64()
	}
	od.ProfitRate = od.Profit / enterValue
	if math.IsNaN(od.ProfitRate) || math.IsInf(od.ProfitRate, 0) {
		od.ProfitRate = 0
		return
	}
	maxPft, maxDown := lot.MaxPftRate, lot.MaxDrawDown
	defer func() {
		if lot.MaxPftRate != maxPft || lot.MaxDrawDown != maxDown {
			m.markDirtyLocked()
		}
	}()
	if od.ProfitRate > lot.MaxPftRate {
		lot.MaxPftRate = od.ProfitRate
	} else if m.Deps.Orders.LegacyOrderMetrics() {
		if lot.MaxPftRate > 0 {
			lot.MaxDrawDown = (lot.MaxPftRate - od.ProfitRate) / lot.MaxPftRate
		} else {
			lot.MaxDrawDown = -od.ProfitRate
		}
	} else {
		lot.MaxDrawDown = min(lot.MaxDrawDown, od.Profit, 0)
	}
	od.MaxPftRate, od.MaxDrawDown = lot.MaxPftRate, lot.MaxDrawDown
}

// captureExitScopeLocked records, when a new explicit reduction command shows
// up in the lot metadata, whether it covered the whole position held at that
// moment. The metadata keeps the command's size after it filled, so the fact
// cannot be re-derived later from held quantity.
func (m *TSOrderMgr) captureExitScopeLocked(lot *HubProjectedLot) {
	md := lot.Record.Metadata
	if md.ExitQuantitySteps <= 0 {
		return
	}
	sig := fmt.Sprintf("%s/%d", md.ExitTag, md.ExitQuantitySteps)
	if lot.ExitSig == sig {
		return
	}
	lot.ExitSig = sig
	lot.ExitFull = md.ExitQuantitySteps >= lot.Entered-lot.Exited
	m.markDirtyLocked()
}
