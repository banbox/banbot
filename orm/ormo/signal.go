package ormo

import "math"

// An order always lives on an actual instrument (Sid, Symbol): the contract in effect when a strategy running on
// a continuous instrument signalled. The continuous instrument is recorded as the order's signal source, which
// is what the strategy job of that instrument owns the order by. Orders of ordinary jobs have no signal source
// and are owned by their own instrument.

// SetSignal records the continuous instrument whose job owns the order.
func (i *InOutOrder) SetSignal(sid int32, symbol string) {
	if i == nil || sid <= 0 || int64(sid) == i.Sid {
		return
	}
	i.SetInfo(OdInfoSignalSid, int64(sid))
	i.SetInfo(OdInfoSignalSymbol, symbol)
}

// SignalSid is the instrument id of the job that owns the order: the continuous instrument that signalled it, else
// the order's own instrument.
func (i *InOutOrder) SignalSid() int32 {
	if i == nil || i.IOrder == nil {
		return 0
	}
	if sid := i.GetInfoInt64(OdInfoSignalSid); sid > 0 && sid <= math.MaxInt32 {
		return int32(sid)
	}
	return int32(i.Sid)
}

// SignalSymbol is the symbol of the instrument that owns the order, see SignalSid.
func (i *InOutOrder) SignalSymbol() string {
	if i == nil || i.IOrder == nil {
		return ""
	}
	i.loadInfo()
	if sym, ok := i.Info[OdInfoSignalSymbol].(string); ok && sym != "" {
		return sym
	}
	return i.Symbol
}
