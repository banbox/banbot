package pipeline

import (
	"github.com/banbox/banbot/orm"
)

// OpenBarGate is the live-only strategy that decides when a bar that is still open on the wire counts as
// finished. The spider pushes updates of the current bar more often than the bar closes (Interval < TFSecs), so
// the last row of a message may be incomplete. Replayed history never has this problem, which is why the gate is
// injected by the live ingress only and the assemblers know nothing about it.
//
// One gate belongs to one instrument and is used from one goroutine at a time (the ingress lock of the sid).
type OpenBarGate struct {
	wait *orm.DataSeries
}

// Wait is the bar held back, nil when none is.
func (g *OpenBarGate) Wait() *orm.DataSeries { return g.wait }

// Reset drops the held bar.
func (g *OpenBarGate) Reset() { g.wait = nil }

// GateInput describes one message of an open bar stream.
type GateInput struct {
	Rows []*orm.DataSeries
	// IntervalSecs is the update interval of the stream, TFSecs the length of its bars, FinestSecs the length of
	// the smallest bar the consumer builds.
	IntervalSecs, TFSecs, FinestSecs int
	// NowMS is the time of the message; BarEnd gives the end of the bar that starts at timeMS.
	NowMS  int64
	BarEnd func(timeMS int64) int64
	// Ins labels the copy kept of the held bar.
	Ins *orm.Instrument
}

// Admit takes a message whose last row may be open and returns the rows that are finished now:
//   - rows before the last one are finished, as is the bar held from the previous message once a later bar shows;
//   - a lone last row is held until the next message when updates are fast (<= 5s) and the consumer needs bars of
//     a minute or more: it is finished when the next bar appears;
//   - otherwise it counts as finished once less than half an update interval of the bar is left (approximate
//     completion), and is held if more is left.
func (g *OpenBarGate) Admit(in GateInput) []*orm.DataSeries {
	rows := in.Rows
	if len(rows) == 0 {
		return nil
	}
	lastIdx := len(rows) - 1
	doneRows, lastRow := rows[:lastIdx], rows[lastIdx]
	if g.wait != nil && g.wait.TimeMS < lastRow.TimeMS {
		doneRows = append([]*orm.DataSeries{g.wait}, doneRows...)
		g.wait = nil
	}
	if len(doneRows) > 0 {
		return doneRows
	}
	if in.IntervalSecs <= 5 && in.FinestSecs >= 60 {
		g.wait = lastRow.CloneWithExSymbol(in.Ins)
		return nil
	}
	endLackSecs := int((in.BarEnd(lastRow.TimeMS) - in.NowMS) / 1000)
	if endLackSecs*2 < in.IntervalSecs {
		return []*orm.DataSeries{lastRow}
	}
	g.wait = lastRow.CloneWithExSymbol(in.Ins)
	return nil
}
