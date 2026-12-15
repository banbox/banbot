package orders

import (
	"errors"
	"sort"
	"strings"
	"time"

	exacct "github.com/banbox/banbot/execution/account"
	"go.uber.org/zap"
)

// Retention of finished commands.
//
// Journal.Commands is what makes a command idempotent (the same key never runs twice), what a restart resumes
// (unfinished commands) and what an approval reads as evidence of its outcome. It would grow with every command
// the account ever issued, and the journal is rewritten whole on every real save, so a finished command leaves it
// like a settled lot does (ts_order_retention.go): after finishedCommandRetention, and earlier when the table is
// over maxJournalCommands, oldest first. What is never dropped: an unfinished command, a command whose order
// still has an open lot, an undelivered callback or a pending plan (ResumeCommands, the entry-end tag lookup and
// the lot seating of Order read them). Finished edits are the one exception to the open-order rule: their ids are
// generated, never replayed and never read once finished, so they leave by age alone and leave no tombstone.
//
// A dropped command is remembered in Journal.RetiredCommands (key to the time it was dropped), so an entry or exit
// whose CommandID arrives again is refused with ErrCommandRetired instead of being executed a second time; the
// approval evidence of such a key answers hub_expired. Tombstones are forgotten after retiredCommandMemory, or
// oldest first beyond maxRetiredCommands.
//
// If the table is over the cap and nothing more can be dropped (everything left is unfinished or open) nothing is
// evicted: a typed warning (journalCommandsOverCap) is logged at most every commandCapWarnEvery and counted in
// CommandCapHits.
const (
	// finishedCommandRetention: a replayed or approval-checked command is minutes old in every realistic case
	// (a strategy re-sending the bar it was restarted on, an operator confirming a pending approval); a day
	// leaves a long margin without carrying a trading history. Longer than settledLotRetention because a command
	// id is replayed after a restart where a lot is only displayed.
	finishedCommandRetention = 24 * time.Hour
	// maxJournalCommands bounds the table for a busy account: at ~0.45 KB a record the journal stays near 2 MB
	// (100k records were 45 MB and 110-180 ms per save).
	maxJournalCommands = 5000
	// retiredCommandMemory: how long a dropped id is still recognised as a duplicate. Same as retiredLotMemory.
	retiredCommandMemory = 30 * 24 * time.Hour
	// maxRetiredCommands bounds the tombstones (~60 B each, ~1.2 MB).
	maxRetiredCommands     = 20000
	commandSweepEvery      = time.Minute
	commandCapWarnEvery    = 10 * time.Minute
	journalCommandsOverCap = "journal_commands_over_cap"
)

// ErrCommandRetired answers a command id that was executed and whose record has been dropped: it is a duplicate
// and is not executed again.
var ErrCommandRetired = errors.New("biz: command id was already executed and its record has expired")

// finishCommandLocked records that a command is finished (m.Mu held): done, and refused for good if rejected.
func (m *TSOrderMgr) finishCommandLocked(c *HubFrozenCommand, rejected bool) {
	c.Done, c.Rejected = true, rejected
	c.DoneMS = m.committer().now().UnixMilli()
}

// commandRetiredLocked reports whether key was executed and dropped.
func (m *TSOrderMgr) commandRetiredLocked(key string) bool {
	_, ok := m.Journal.RetiredCommands[key]
	return ok
}

// CommandCapHits counts the sweeps that found the command table over its cap with nothing droppable.
func (m *TSOrderMgr) CommandCapHits() int64 { return m.commandCapHits.Load() }

func isEditCommand(c *HubFrozenCommand) bool {
	return c.Exit == nil && c.Pending != nil && c.Pending.Action != exacct.PendingCreate
}

func commandOrderID(c *HubFrozenCommand) int64 {
	if c.OrderID > 0 || c.Exit == nil {
		return c.OrderID
	}
	return c.Exit.OrderID
}

// retireCommandsLocked drops the finished commands past their retention (and the oldest ones over the cap). The
// caller holds m.Mu in a LockClean section on a completely replayed page; every change is marked. It scans at most
// once per commandSweepEvery, so the idle poll pays one comparison.
func (m *TSOrderMgr) retireCommandsLocked(now int64) {
	if now < m.commandSweepAt {
		return
	}
	m.commandSweepAt = now + commandSweepEvery.Milliseconds()
	retention := finishedCommandRetention.Milliseconds()
	due := false
	for _, c := range m.Journal.Commands {
		if !c.Done {
			continue
		}
		if c.DoneMS == 0 { // finished before the time was recorded: its retention starts now
			c.DoneMS = now
			m.markDirtyLocked()
		} else if now-c.DoneMS >= retention {
			due = true
		}
	}
	over := len(m.Journal.Commands) - maxJournalCommands
	if !due && over <= 0 {
		return
	}
	pinned := m.pinnedOrdersLocked()
	var drop []string
	var young []string // finished, droppable, still within the retention: dropped oldest first when over the cap
	for key, c := range m.Journal.Commands {
		if !c.Done || c.DoneMS == 0 || !m.commandDroppableLocked(c, pinned) {
			continue
		}
		if now-c.DoneMS >= retention {
			drop = append(drop, key)
		} else if over > len(drop) {
			young = append(young, key)
		}
	}
	if over > len(drop) && len(young) > 0 {
		sort.Slice(young, func(i, j int) bool {
			a, b := m.Journal.Commands[young[i]], m.Journal.Commands[young[j]]
			if a.DoneMS != b.DoneMS {
				return a.DoneMS < b.DoneMS
			}
			return young[i] < young[j]
		})
		drop = append(drop, young[:min(len(young), over-len(drop))]...)
	}
	if len(drop) > 0 {
		m.dropCommandsLocked(drop, now)
	}
	if len(m.Journal.Commands) > maxJournalCommands {
		m.warnCommandCapLocked(now)
	}
}

// pinnedOrdersLocked lists the orders that keep their commands: an open lot, a callback not yet delivered, an
// unfinished command.
func (m *TSOrderMgr) pinnedOrdersLocked() map[int64]bool {
	pinned := m.unsettledOrdersLocked()
	for _, lot := range m.Journal.Lots {
		if !lot.viewSettled {
			pinned[lot.Record.Metadata.OrderID] = true
		}
	}
	return pinned
}

// commandDroppableLocked: a finished command may go unless its order or lot is still alive.
func (m *TSOrderMgr) commandDroppableLocked(c *HubFrozenCommand, pinned map[int64]bool) bool {
	if isEditCommand(c) {
		return true
	}
	if id := commandOrderID(c); id > 0 && pinned[id] {
		return false
	}
	if c.Pending != nil {
		key := hubLotKey(c.Pending.Strategy, c.Pending.Lot)
		if m.Journal.Plans[key] != nil {
			return false
		}
		if lot := m.Journal.Lots[key]; lot != nil && !lot.viewSettled {
			return false
		}
	}
	return true
}

func (m *TSOrderMgr) dropCommandsLocked(keys []string, now int64) {
	for _, key := range keys {
		c := m.Journal.Commands[key]
		delete(m.Journal.Commands, key)
		if isEditCommand(c) {
			continue
		}
		if m.Journal.RetiredCommands == nil {
			m.Journal.RetiredCommands = map[string]int64{}
		}
		m.Journal.RetiredCommands[key] = now
	}
	m.markDirtyLocked()
	m.Deps.Logger().Debug("hub journal: finished commands retired", zap.Int("commands", len(keys)), zap.Int("kept", len(m.Journal.Commands)))
}

func (m *TSOrderMgr) warnCommandCapLocked(now int64) {
	m.commandCapHits.Add(1)
	if now < m.commandCapWarnAt {
		return
	}
	m.commandCapWarnAt = now + commandCapWarnEvery.Milliseconds()
	unfinished := 0
	for _, c := range m.Journal.Commands {
		if !c.Done {
			unfinished++
		}
	}
	m.Deps.Logger().Warn("hub journal: the command table is over its cap and every command left is unfinished or belongs to an open order; none is evicted",
		zap.String("code", journalCommandsOverCap), zap.Int("commands", len(m.Journal.Commands)), zap.Int("unfinished", unfinished), zap.Int("cap", maxJournalCommands))
}

// forgetRetiredCommandsLocked drops the command tombstones past their memory, and the oldest ones beyond the cap.
// It runs inside forgetRetiredLocked's interval.
func (m *TSOrderMgr) forgetRetiredCommandsLocked(now int64) {
	for key, at := range m.Journal.RetiredCommands {
		if now-at >= retiredCommandMemory.Milliseconds() {
			delete(m.Journal.RetiredCommands, key)
			m.markDirtyLocked()
		}
	}
	if over := len(m.Journal.RetiredCommands) - maxRetiredCommands; over > 0 {
		keys := make([]string, 0, len(m.Journal.RetiredCommands))
		for key := range m.Journal.RetiredCommands {
			keys = append(keys, key)
		}
		sort.Slice(keys, func(i, j int) bool {
			a, b := m.Journal.RetiredCommands[keys[i]], m.Journal.RetiredCommands[keys[j]]
			if a != b {
				return a < b
			}
			return strings.Compare(keys[i], keys[j]) < 0
		})
		for _, key := range keys[:over] {
			delete(m.Journal.RetiredCommands, key)
		}
		m.markDirtyLocked()
	}
}
