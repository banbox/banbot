package orders

import (
	exacct "github.com/banbox/banbot/execution/account"

	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/banbox/banbot/execution/ledger"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/strat"
	"go.uber.org/zap"
)

const (
	HubFollowupAttempts   = 3
	HubFollowupMaxBackoff = 30 * time.Second
	HubFollowupLadder     = "/lad"
	hubFollowupOCO        = "/oco"
)

// hubLotPlan carries the robot-side orchestration state of one lot.
type HubLotPlan struct {
	OCOGroup     string    `json:",omitempty"`
	OCOCancelled bool      `json:",omitempty"` // cancel_entry accepted (or sibling already inactive)
	Ladder       *TpLadder `json:",omitempty"`
	Cmd          string    `json:",omitempty"` // in-flight Followups key
}

type HubFollowup struct {
	Pending  *exacct.PendingCommand
	Kind     string
	BE       bool `json:",omitempty"` // the command carried the break-even stop tightening
	Attempts int  `json:",omitempty"`
}

type hubBackoff struct {
	Fails int
	Until time.Time
}

func newHubLotPlan(req *strat.EnterReq, mid float64) (*HubLotPlan, error) {
	if len(req.TakeProfits) == 0 && req.OCOGroup == "" {
		return nil, nil
	}
	plan := &HubLotPlan{OCOGroup: req.OCOGroup}
	var err error
	if plan.Ladder, err = NewTPLadder(req, ladderReference(req, mid)); err != nil {
		return nil, err
	}
	return plan, nil
}

func (m *TSOrderMgr) lotAverage(lot *HubProjectedLot) dnum.Dec {
	i, ok := m.Config.Bridge.Instruments[lot.Record.Metadata.Symbol]
	if !ok || lot.Entered <= 0 {
		return dnum.Zero
	}
	return i.AveragePrice(lot.Entered, lot.EntryCost)
}

// ladderStep advances a copy of the ladder from owner facts. It reports whether
// the owner's take-profit differs from what the ladder wants (or a break-even
// tightening is outstanding), i.e. whether a set_protections is needed.
func (m *TSOrderMgr) LadderStep(l TpLadder, lot *HubProjectedLot, p ledger.PendingDefinition, held int64) (TpLadder, bool) {
	owner := protectionSpec(p.Specs, ledger.TakeProfitProtection)
	done := p.Order.ProtectionDone[string(ledger.TakeProfitProtection)] && held != 0 && p.Order.Exit != nil && p.Order.Exit.State == ledger.Filled
	switch {
	case l.Index < len(l.Rungs) && done && sameTPSpec(owner, l.TpSpec()):
		// The rung we installed has executed. Without the equality check an
		// advance whose command was lost would count the same execution twice.
		l.Resolved = true
		l.Advance()
	case !l.Resolved && done:
		l.Resolved = true
	case !l.Resolved && lot.Entered > 0 && !done:
		if avg := m.lotAverage(lot).InexactFloat64(); avg > 0 {
			resolved := l
			if resolved.resolve(avg) {
				l = resolved
			}
		}
		l.Resolved = true
	}
	if l.Resolved && held != 0 {
		l.Rungs = append([]strat.TakeProfitTarget(nil), l.Rungs...) // l is a value copy; do not mutate the journaled slice
		l.SkipTinyRungs(held)
	}
	if l.BEPending {
		// Reconcile against the owner's actual stop, never against what was sent:
		// a refused or dropped command leaves the flag set until the stop is tight.
		if avg := m.lotAverage(lot); avg.IsPositive() && stopTightened(protectionSpec(p.Specs, ledger.StopLossProtection), p.Order.ProtectionLevels[string(ledger.StopLossProtection)], avg, l.Short) {
			l.BEPending = false
		}
	}
	need := l.BEPending || l.Index < len(l.Rungs) && !sameTPSpec(owner, l.TpSpec())
	return l, need
}

// ladderSpecs rebuilds the COMPLETE protection set (set_protections replaces
// it): stop-loss and trailing are carried over from base, take-profit comes
// from the ladder and the stop-loss is tightened when a break-even is pending.
func (m *TSOrderMgr) ladderSpecs(l TpLadder, base []ledger.PositionProtection, prepared map[string]dnum.Dec, avg dnum.Dec) []ledger.PositionProtection {
	var out []ledger.PositionProtection
	seen := map[ledger.ProtectionKind]bool{}
	for _, s := range base {
		seen[s.Kind] = true
		switch s.Kind {
		case ledger.TakeProfitProtection:
			s = l.TpSpec()
		case ledger.StopLossProtection:
			level := prepared[string(ledger.StopLossProtection)]
			if l.BEPending && avg.IsPositive() {
				s = tightenStop(s, level, avg, l.Short)
			} else if level.IsPositive() {
				s.Level, s.Distance = level, dnum.Zero
			}
		}
		out = append(out, s)
	}
	if !seen[ledger.TakeProfitProtection] {
		out = append(out, l.TpSpec())
	}
	if !seen[ledger.StopLossProtection] && l.BEPending && avg.IsPositive() {
		out = append(out, tightenStop(ledger.PositionProtection{Kind: ledger.StopLossProtection}, dnum.Zero, avg, l.Short))
	}
	return out
}

func hubFollowupID(commandID string) bool {
	return strings.HasSuffix(commandID, HubFollowupLadder) || strings.HasSuffix(commandID, hubFollowupOCO)
}

type hubOCOKey struct{ strategy, symbol, group string }

func ocoOpen(p ledger.PendingDefinition) bool {
	e := p.Order.Entry
	return !p.Order.Canceled && e.State != ledger.Canceled && e.State != ledger.Expired && e.State != ledger.Filled
}

// orchestrateLocked runs the ladder / OCO reconciliation after a fully replayed
// projection page. snap is that page's account snapshot. It returns only
// errors that must stop the robot (journal persistence, writer sequence); an
// owner refusal or a failed send is logged, retried and eventually recomputed.
//
// It runs in the idle poll's clean-locked section: a pass that only looks (every plan waiting for the owner or for a
// back-off) mutates nothing and marks nothing. Every step that changes the journal other than the dropped
// follow-up of a finished lot (marked where it happens) ends in saveLocked (a freeze, a send's outcome, a plan
// flag), and a section that saved always writes again at the page end, so those steps need no mark.
func (m *TSOrderMgr) orchestrateLocked(snap ledger.AccountSnapshot) error {
	if len(m.Journal.Plans) == 0 {
		return nil
	}
	held := map[string]int64{}
	for _, l := range snap.Lots {
		held[hubLotKey(l.Strategy, l.ID)] = l.SignedSteps
	}
	keys := make([]string, 0, len(m.Journal.Plans))
	for k := range m.Journal.Plans {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	filled := func(k string) bool {
		lot, p := m.Journal.Lots[k], m.Pending[k]
		return lot != nil && (lot.Entered > 0 || held[k] != 0 || p.Order.Entry.FilledSteps > 0)
	}
	won := map[hubOCOKey]bool{}
	for _, k := range keys {
		if plan := m.Journal.Plans[k]; plan.OCOGroup != "" && filled(k) {
			md := m.Journal.Lots[k].Record.Metadata
			won[hubOCOKey{md.StrategyName, md.Symbol, plan.OCOGroup}] = true
		}
	}
	now := m.committer().now()
	for _, k := range keys {
		plan, lot := m.Journal.Plans[k], m.Journal.Lots[k]
		if lot == nil {
			continue
		}
		p, active := m.Pending[k]
		if !active {
			if plan.Cmd != "" && lot.Terminal {
				m.markDirtyLocked() // no save follows in this step
				delete(m.Journal.Followups, plan.Cmd)
				plan.Cmd = ""
			}
			continue
		}
		if plan.Cmd != "" {
			if f := m.Journal.Followups[plan.Cmd]; f != nil && f.Pending != nil {
				if b := m.Backoff[k]; b != nil && now.Before(b.Until) {
					continue // waiting out a back-off: nothing to do, nothing changed
				}
			}
			if err := m.RetryFollowupLocked(k, plan, p, now); err != nil {
				return err
			}
			continue
		}
		if b := m.Backoff[k]; b != nil && now.Before(b.Until) {
			continue
		}
		md := lot.Record.Metadata
		if plan.OCOGroup != "" && !plan.OCOCancelled && won[hubOCOKey{md.StrategyName, md.Symbol, plan.OCOGroup}] && !filled(k) {
			if !ocoOpen(p) {
				plan.OCOCancelled = true // already cancelled/expired: nothing to send
				if err := m.saveLocked(); err != nil {
					return err
				}
				continue
			}
			if err := m.sendOCOCancelLocked(k, plan, lot, now); err != nil {
				return err
			}
			continue
		}
		if plan.Ladder != nil && !lot.Terminal {
			if next, need := m.LadderStep(*plan.Ladder, lot, p, held[k]); need {
				if err := m.sendLadderLocked(k, plan, lot, now); err != nil {
					return err
				}
			} else if plan.Ladder.BEPending && !next.BEPending {
				// The owner's stop is already at break-even (e.g. a user edit landed).
				plan.Ladder.BEPending = false
				if err := m.saveLocked(); err != nil {
					return err
				}
			}
		}
	}
	return m.PruneLocked()
}

// freshLocked re-reads the authoritative definition and holdings. Follow-ups are
// frozen from it, never from the possibly older projection page.
func (m *TSOrderMgr) freshLocked(k string, lot *HubProjectedLot) (ledger.PendingDefinition, int64, bool, error) {
	definitions, err := m.Config.Client.PendingOrders(m.Ctx, m.Config.Account)
	if err != nil {
		return ledger.PendingDefinition{}, 0, false, err
	}
	snap, err := m.Config.Client.Snapshot(m.Ctx, m.Config.Account)
	if err != nil {
		return ledger.PendingDefinition{}, 0, false, err
	}
	var held int64
	for _, l := range snap.Lots {
		if hubLotKey(l.Strategy, l.ID) == k {
			held = l.SignedSteps
		}
	}
	for _, d := range definitions {
		if hubLotKey(d.Order.Strategy, d.Order.Lot) == k {
			return d, held, true, nil
		}
	}
	return ledger.PendingDefinition{}, held, false, nil
}

func (m *TSOrderMgr) FailFollowupLocked(k string) {
	if m.Backoff == nil {
		m.Backoff = map[string]*hubBackoff{}
	}
	b := m.Backoff[k]
	if b == nil {
		b = &hubBackoff{}
		m.Backoff[k] = b
	}
	b.Fails++
	d := min(HubFollowupMaxBackoff, 500*time.Millisecond<<min(b.Fails-1, 10))
	b.Until = m.committer().now().Add(d)
}

// freezeFollowupLocked assigns identity/sequence, journals the command, and
// sends it. The journal is saved before the send. A follow-up is sent past the
// sender's lanes, so it waits while the strategy has an unsent exit, edit or
// new entry that its higher sequence would invalidate; a failing entry does not
// hold it back.
func (m *TSOrderMgr) freezeFollowupLocked(k string, plan *HubLotPlan, lot *HubProjectedLot, p ledger.PendingDefinition, kind string, build func(*exacct.PendingCommand), commit func()) error {
	strategy := lot.Record.Strategy
	for _, c := range m.Journal.Commands {
		if !c.Done && commandStrategy(c) == strategy && (commandRank(c) > 0 || c.sendFails == 0) {
			m.wakeSender()
			return nil // recomputed by a later pass
		}
	}
	id, epoch, seq, err := m.nextLocked(strategy)
	if err != nil {
		return err
	}
	command := &exacct.PendingCommand{ID: id + kind, Strategy: strategy, StrategyEpoch: epoch, StrategySequence: seq, Lot: lot.Record.Lot, ExpectedRevision: p.CommandRevision}
	build(command)
	if m.Journal.Followups == nil {
		m.Journal.Followups = map[string]*HubFollowup{}
	}
	f := &HubFollowup{Pending: command, Kind: kind}
	m.Journal.Followups[command.ID] = f
	plan.Cmd = command.ID
	commit()
	f.BE = kind == HubFollowupLadder && plan.Ladder != nil && plan.Ladder.BEPending
	if err = m.saveLocked(); err != nil {
		return err
	}
	return m.SendFollowupLocked(k, plan, f, m.committer().now())
}

func (m *TSOrderMgr) sendLadderLocked(k string, plan *HubLotPlan, lot *HubProjectedLot, now time.Time) error {
	p, held, ok, err := m.freshLocked(k, lot)
	if err != nil {
		return err
	}
	if !ok {
		return nil
	}
	next, need := m.LadderStep(*plan.Ladder, lot, p, held)
	if !need || held == 0 && lot.Entered == 0 {
		return nil
	}
	avg := m.lotAverage(lot)
	if LadderBEBlocked(next, avg) {
		// Do not freeze a command that claims the break-even tightening while the
		// average is unknown; the flag survives until it is.
		m.Deps.Logger().Warn("hub ladder break-even postponed: entry average unknown", zap.String("lot", string(lot.Record.Lot)))
		m.FailFollowupLocked(k)
		return nil
	}
	if next.Skipped > plan.Ladder.Skipped {
		m.Deps.Logger().Warn("hub ladder rung below one quantity step merged into the next rung", zap.String("lot", string(lot.Record.Lot)), zap.Int("rung", next.Index), zap.Int64("held_steps", held))
	}
	specs := m.ladderSpecs(next, p.Specs, p.Order.ProtectionLevels, avg)
	progress := next.Index != plan.Ladder.Index
	m.Deps.Logger().Info("hub take-profit ladder update", zap.String("lot", string(lot.Record.Lot)), zap.Int("rung", next.Index), zap.Bool("advanced", progress), zap.Float64("remaining_share", next.Remaining))
	return m.freezeFollowupLocked(k, plan, lot, p, HubFollowupLadder, func(c *exacct.PendingCommand) {
		c.Action, c.Protections = exacct.PendingSetProtections, specs
	}, func() { *plan.Ladder = next })
}

func (m *TSOrderMgr) sendOCOCancelLocked(k string, plan *HubLotPlan, lot *HubProjectedLot, now time.Time) error {
	p, held, ok, err := m.freshLocked(k, lot)
	if err != nil {
		return err
	}
	if !ok || held != 0 || lot.Entered > 0 || p.Order.Entry.FilledSteps > 0 || !ocoOpen(p) {
		return nil
	}
	md := lot.Record.Metadata
	md.ExitTag = ExitTagOCOCancel
	m.Deps.Logger().Info("hub OCO sibling cancelled", zap.String("symbol", md.Symbol), zap.String("group", plan.OCOGroup), zap.Int64("order_id", md.OrderID))
	return m.freezeFollowupLocked(k, plan, lot, p, hubFollowupOCO, func(c *exacct.PendingCommand) {
		c.Action, c.Metadata = exacct.PendingCancelEntry, &md
	}, func() {})
}

func (m *TSOrderMgr) finishFollowupLocked(k string, plan *HubLotPlan, f *HubFollowup) error {
	delete(m.Journal.Followups, plan.Cmd)
	plan.Cmd = ""
	switch f.Kind {
	case hubFollowupOCO:
		plan.OCOCancelled = true
	case HubFollowupLadder:
		if f.BE && plan.Ladder != nil {
			plan.Ladder.BEPending = false
		}
	}
	delete(m.Backoff, k)
	return m.saveLocked()
}

// sendFollowupLocked sends the frozen command. It never returns an owner or
// transport refusal; those are counted and handled by retry/abandon.
func (m *TSOrderMgr) SendFollowupLocked(k string, plan *HubLotPlan, f *HubFollowup, now time.Time) error {
	_, err := m.Config.Client.ApplyPendingCommand(m.Ctx, m.Config.Account, *f.Pending)
	if err == nil {
		m.noteAcceptedLocked(&HubFrozenCommand{Pending: f.Pending})
		return m.finishFollowupLocked(k, plan, f)
	}
	if m.Ctx.Err() != nil {
		return nil
	}
	f.Attempts++
	m.Deps.Logger().Warn("hub follow-up command failed", zap.String("command", f.Pending.ID), zap.String("action", string(f.Pending.Action)), zap.Int("attempt", f.Attempts), zap.Error(err))
	if f.Attempts >= HubFollowupAttempts {
		// A replay of an applied ID succeeds, so a repeated failure means the
		// owner did not apply it (refused, stale revision or sequence). The
		// reconciliation recomputes from fresh owner state after a back-off.
		m.Deps.Logger().Warn("hub follow-up command abandoned; it will be recomputed", zap.String("command", f.Pending.ID))
		delete(m.Journal.Followups, plan.Cmd)
		plan.Cmd = ""
		m.FailFollowupLocked(k)
	} else {
		if m.Backoff == nil {
			m.Backoff = map[string]*hubBackoff{}
		}
		m.Backoff[k] = &hubBackoff{Fails: f.Attempts, Until: now.Add(250 * time.Millisecond << f.Attempts)}
	}
	return m.saveLocked()
}

func (m *TSOrderMgr) RetryFollowupLocked(k string, plan *HubLotPlan, p ledger.PendingDefinition, now time.Time) error {
	f := m.Journal.Followups[plan.Cmd]
	if f == nil || f.Pending == nil {
		plan.Cmd = ""
		return m.saveLocked()
	}
	if b := m.Backoff[k]; b != nil && now.Before(b.Until) {
		return nil
	}
	return m.SendFollowupLocked(k, plan, f, now)
}

// pruneLocked drops plans that can no longer act: closed lots, and plans whose
// entry command was refused. An OCO member is kept while a sibling is unresolved.
func (m *TSOrderMgr) PruneLocked() error {
	changed := false
	for k, plan := range m.Journal.Plans {
		lot := m.Journal.Lots[k]
		drop := false
		if lot == nil {
			drop = true
			for _, c := range m.Journal.Commands {
				if c.Pending != nil && c.Pending.Create != nil && hubLotKey(c.Pending.Strategy, c.Pending.Lot) == k && !c.Rejected {
					drop = false
				}
			}
		} else if plan.OCOCancelled && lot.Entered == 0 && plan.Cmd == "" {
			// A cancelled OCO loser never fills and is never archived.
			drop = true
		} else if lot.Archived && plan.Cmd == "" {
			drop = true
			if plan.OCOGroup != "" {
				md := lot.Record.Metadata
				for k2, other := range m.Journal.Plans {
					if k2 == k || other.OCOGroup != plan.OCOGroup || other.OCOCancelled {
						continue
					}
					if l2 := m.Journal.Lots[k2]; l2 != nil && l2.Record.Metadata.StrategyName == md.StrategyName && l2.Record.Metadata.Symbol == md.Symbol && l2.Entered == 0 && !l2.Terminal {
						drop = false
					}
				}
			}
		}
		if drop {
			delete(m.Journal.Plans, k)
			changed = true
		}
	}
	if changed {
		return m.saveLocked()
	}
	return nil
}

// hubRejectLadderPlan documents the up-front rejection used by enterLocked.
func hubRejectLadderPlan(m *TSOrderMgr, name, symbol, tag string, err error) error {
	m.Deps.Logger().Warn("entry rejected: take-profit ladder / OCO group cannot be expressed on the Hub path",
		zap.String("strategy", name), zap.String("symbol", symbol), zap.String("tag", tag), zap.Error(err))
	return fmt.Errorf("%w: %v", tsRefused(hubDropLadder), err)
}

// ladderSpecsFromBase replaces the take-profit of a creation spec set by the first rung.
func ladderSpecsFromBase(l TpLadder, base []ledger.PositionProtection) []ledger.PositionProtection {
	var m TSOrderMgr
	return m.ladderSpecs(l, base, nil, dnum.Zero)
}
