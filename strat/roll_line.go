package strat

import (
	"strconv"

	"github.com/banbox/banbot/orm"
)

// The roll table of a continuous instrument as the feeder of its series runs on it. The data layer publishes it
// (NoteRollLine) whenever the feeder anchors or reloads; consumers that must reconstruct a roll they did not see
// as an event (a restart after the roll took effect, see biz/roll_reconcile.go) read it back.

// NoteRollLine records the roll table of the continuous instrument sid. Tables are append-only: a table with
// fewer points than the recorded one is a stale read and is ignored.
func (s *State) NoteRollLine(sid int32, line *orm.FactorLine) {
	if s == nil || sid <= 0 || !line.Continuous() {
		return
	}
	s.mappedMu.Lock()
	defer s.mappedMu.Unlock()
	if s.rollLines == nil {
		s.rollLines = make(map[int32]*orm.FactorLine)
	}
	if cur := s.rollLines[sid]; cur != nil && len(cur.Points) > len(line.Points) {
		return
	}
	s.rollLines[sid] = line
}

// RollLineOf returns the recorded roll table of the continuous instrument sid, nil when none is known.
func (s *State) RollLineOf(sid int32) *orm.FactorLine {
	if s == nil {
		return nil
	}
	s.mappedMu.RLock()
	defer s.mappedMu.RUnlock()
	return s.rollLines[sid]
}

// RollPath describes how a position on the contract from moved to the contract in effect (State.MappedOf) of the
// continuous instrument sid, from its roll table: the time of the roll that put the series on the contract in
// effect (the start of that table point: the same value the AdjEvent of the roll carries as TimeMS) and the ratio
// that converts a price level of from to one of the contract in effect (the product of the PriceRatio of each
// roll on the way). ok is false when the table does not hold the path.
func (s *State) RollPath(sid int32, from *orm.Instrument) (rollMS int64, ratio float64, ok bool) {
	mapped := s.MappedOf(sid)
	line := s.RollLineOf(sid)
	if mapped == nil || from == nil || line.Empty() {
		return 0, 0, false
	}
	pts := line.Points
	last := -1
	for i := len(pts) - 1; i >= 0; i-- {
		if pts[i].SubID == mapped.ID {
			last = i
			break
		}
	}
	if last < 0 || mapped.ID == from.ID {
		return 0, 0, false
	}
	ratio = 1
	for i := last; i > 0; i-- {
		if pts[i].SubID == pts[i-1].SubID {
			continue
		}
		evt := line.EventAt(nil, pts[i].StartMS)
		if evt == nil {
			continue
		}
		ratio *= evt.PriceRatio
		if pts[i-1].SubID == from.ID {
			return pts[last].StartMS, ratio, true
		}
	}
	return 0, 0, false
}

// RollEntryCommandID is the command identity of the entry leg that continues the order orderID at a roll
// (StratJob.RollEntry). It is derived from the old leg alone, so an order manager that persists commands (the Hub)
// answers a replayed roll with the entry it already holds instead of a second one.
func RollEntryCommandID(orderID int64) string {
	return "roll-enter-" + strconv.FormatInt(orderID, 10)
}

// RollExitCommandID is the command identity of the exit of the old leg orderID at a roll or an expiry guard exit
// (tag is core.ExitTagRoll / core.ExitTagExpiryGuard).
func RollExitCommandID(tag string, orderID int64) string {
	return tag + "-exit-" + strconv.FormatInt(orderID, 10)
}

// RollEntryRequest builds the entry that continues a position on the contract in effect: same direction, quantity
// and entry tag, the protective levels of the old leg (raw prices of the old contract) converted by ratio. It is
// what StratJob.RollEntry holds, for callers that rebuild a roll from a record (a restart).
func RollEntryRequest(strategy string, orderID int64, tag string, short bool, qty, leverage, stopLoss, takeProfit, ratio float64) *EnterReq {
	req := &EnterReq{Tag: tag, Short: short, Amount: qty, Leverage: leverage, StratName: strategy, Rolled: true, CommandID: RollEntryCommandID(orderID)}
	if stopLoss > 0 && ratio > 0 {
		req.StopLoss = stopLoss * ratio
	}
	if takeProfit > 0 && ratio > 0 {
		req.TakeProfit = takeProfit * ratio
	}
	return req
}

// HoldRollEntry holds an entry built by RollEntryRequest like RollEntry does, unless the job already holds one
// with the same command identity.
func (e JobEngine) HoldRollEntry(req *EnterReq) {
	s := e.job
	if s == nil || req == nil {
		return
	}
	state := s.executionState()
	state.mu.Lock()
	defer state.mu.Unlock()
	for _, held := range s.rollEntries {
		if held.CommandID != "" && held.CommandID == req.CommandID {
			return
		}
	}
	s.rollEntries = append(s.rollEntries, req)
}

// FirstRollCheck is true once per continuous instrument and process: the caller reconciles the rolls a restart
// interrupted (biz/roll_reconcile.go) on its first live bar.
func (s *State) FirstRollCheck(sid int32) bool {
	if s == nil {
		return false
	}
	s.mappedMu.Lock()
	defer s.mappedMu.Unlock()
	if s.rollChecked == nil {
		s.rollChecked = make(map[int32]bool)
	}
	if s.rollChecked[sid] {
		return false
	}
	s.rollChecked[sid] = true
	return true
}
