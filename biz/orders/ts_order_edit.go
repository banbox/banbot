package orders

import (
	exacct "github.com/banbox/banbot/execution/account"

	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/notify"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"go.uber.org/zap"
)

// hubFollowupEdit ends the command ID of an edit (limit, protections, exit
// limit). The owner reports every accepted command as a StrategyAccepted event
// with the entry/exit intent kind; the suffix lets the projection tell an edit
// from a created entry or a requested exit, also after a restart or replay.
const hubFollowupEdit = "/edt"

// hubEditAttempts bounds the sends of one frozen edit: it is never resent forever.
const hubEditAttempts = 3

// hubEditRebuilds bounds how often a refused edit is rebuilt on a newer state of its lot.
const hubEditRebuilds = 5

// errHubEditUnconfirmed: an edit was frozen and sent but the owner has not
// acknowledged it (and did not refuse it). It stays frozen and is resent, up to
// hubEditAttempts sends in total, then dropped.
var errHubEditUnconfirmed = errors.New("biz: Hub edit not confirmed")

func hubEditID(commandID string) bool { return strings.HasSuffix(commandID, hubFollowupEdit) }

// errHubEditSkipped marks an edit that was not applied and leaves nothing to
// report: the lot is gone or the definition is missing. It never stops the robot.
type errHubEditSkipped struct{ err error }

func (e *errHubEditSkipped) Error() string { return e.err.Error() }

func (e *errHubEditSkipped) Unwrap() error { return e.err }

func hubEditSkip(err error) error { return &errHubEditSkipped{err} }

// HubEdit is what an edit command changes, kept with the frozen command so that it can be rebuilt on a newer
// revision of the lot. A nil or zero field is left as the account holds it.
type HubEdit struct {
	StopLoss   *HubEditTrigger  `json:",omitempty"`
	TakeProfit *HubEditTrigger  `json:",omitempty"`
	Trailing   *HubEditTrailing `json:",omitempty"`
	Limit      float64          `json:",omitempty"` // entry or exit limit, by the command's action
	Rebuilds   int              `json:",omitempty"`
	// Prior is what the older unaccepted edits asked for without the newest one, kept so that a refusal of the
	// newest does not take them down with it.
	Prior *HubEdit `json:",omitempty"`
}

// HubEditTrigger is a stop-loss or take-profit as edited; all zero removes it.
type HubEditTrigger struct {
	Price, Limit, Rate float64
	Tag                string `json:",omitempty"`
	// Floor, on a stop-loss a review moved, is the price (closing FloorRate of the order, 0 = all) that newer edits
	// merged with it may not be looser than; Short is the side of the order.
	Floor, FloorRate float64 `json:",omitempty"`
	Short            bool    `json:",omitempty"`
}

// HubEditTrailing is the trailing stop as edited.
type HubEditTrailing struct{ CallbackPct, ActivationPrice float64 }

// then merges a newer edit of the same lot and action into e: the newer value of every field it sets wins.
func (e HubEdit) then(newer HubEdit) HubEdit {
	if newer.StopLoss != nil {
		e.StopLoss = heldStop(e.StopLoss, newer.StopLoss)
	}
	if newer.TakeProfit != nil {
		e.TakeProfit = newer.TakeProfit
	}
	if newer.Trailing != nil {
		e.Trailing = newer.Trailing
	}
	if newer.Limit != 0 {
		e.Limit = newer.Limit
	}
	e.Rebuilds = newer.Rebuilds
	return e
}

// heldStop is the stop-loss of two merged edits: the newer one, unless it is looser than a review's in the older.
func heldStop(older, newer *HubEditTrigger) *HubEditTrigger {
	if older == nil || older.Floor <= 0 || newer.Floor > 0 {
		return newer
	}
	next := &ormo.ExitTrigger{Price: newer.Price, Rate: newer.Rate}
	if ormo.LooserThanReview(older.Short, older.Floor, older.FloorRate, next) {
		return older
	}
	kept := *newer
	kept.Floor, kept.FloorRate, kept.Short = older.Floor, older.FloorRate, older.Short
	return &kept
}

// beyond is what e asks for that older does not: the part given up when older is sent instead.
func (e HubEdit) beyond(older HubEdit) HubEdit {
	var out HubEdit
	if e.StopLoss != nil && (older.StopLoss == nil || *older.StopLoss != *e.StopLoss) {
		out.StopLoss = e.StopLoss
	}
	if e.TakeProfit != nil && (older.TakeProfit == nil || *older.TakeProfit != *e.TakeProfit) {
		out.TakeProfit = e.TakeProfit
	}
	if e.Trailing != nil && (older.Trailing == nil || *older.Trailing != *e.Trailing) {
		out.Trailing = e.Trailing
	}
	if e.Limit != older.Limit {
		out.Limit = e.Limit
	}
	return out
}

// checkHubEdit applies the owner's protection check to what one edit sets, so that a bad edit is refused on its own
// before it is merged with earlier ones.
func checkHubEdit(e HubEdit) error {
	var req strat.EnterReq
	if t := e.StopLoss; t != nil {
		req.StopLoss, req.StopLossLimit, req.StopLossRate = t.Price, t.Limit, t.Rate
	}
	if t := e.TakeProfit; t != nil {
		req.TakeProfit, req.TakeProfitLimit, req.TakeProfitRate = t.Price, t.Limit, t.Rate
	}
	if t := e.Trailing; t != nil {
		req.CallbackPct, req.ActivationPrice = t.CallbackPct, t.ActivationPrice
	}
	if err := validateRequestNumbers(&req); err != nil {
		return err
	}
	template := ledger.EligibleIntent{ID: "check-edit", Account: ledger.AccountKey{VenueSessionIdentity: "check", Account: "check", SettlementDomain: "check"}, Strategy: "check", Lot: "check", Instrument: "check", Kind: ledger.ExitIntent, Side: ledger.Sell}
	for _, spec := range protectionSpecs(req) {
		if _, _, _, err := ledger.PreparePositionProtection(template, spec, 1, dnum.NewFromInt(1), 0); err != nil {
			return err
		}
	}
	return nil
}

// EditOrder freezes and sends the change a strategy made to od. Edits of one lot are never lost to each other: a
// newer command carries the still unaccepted changes of older ones, and a command the owner refuses as out of date
// is rebuilt on the current state. A change that cannot be applied is reported as a typed rejection of the order
// and the order view returns to what the account holds.
func (m *TSOrderMgr) EditOrder(od *ormo.InOutOrder, action string) {
	if od == nil {
		return
	}
	key := fmt.Sprintf("%d/%s", od.ID, action)
	revision := m.edits.next(key)
	m.Mu.Lock()
	m.started = true
	err := m.editLocked(od, action, nil)
	m.Mu.Unlock()
	var skipped *errHubEditSkipped
	switch {
	case errors.Is(err, errHubEditUnconfirmed):
		m.Deps.Logger().Warn("hub order edit not confirmed by the owner; it is retried", zap.Int64("order_id", od.ID), zap.String("action", action), zap.Error(err))
		return
	case errors.As(err, &skipped):
		m.Deps.Logger().Warn("hub order edit not applied", zap.Int64("order_id", od.ID), zap.String("action", action), zap.Error(skipped.err))
		if m.degraded(skipped.err) {
			// taken before the poll below overwrites od with what the owner holds
			m.retryEdit(editSnapshot(od), action, key, revision, skipped.err)
		}
		err = nil
	case errors.Is(err, errTSEntryRejected):
		err = nil
	}
	if err == nil {
		// A refused or skipped edit is rolled back by the projection, which also reports it.
		if err = m.Poll(false); err != nil && (hubRetryable(err) || m.degraded(err)) {
			m.Deps.Logger().Warn("hub poll after an order edit failed, will retry", zap.Error(err))
			err = nil
		}
	}
	if m.degraded(err) {
		m.Deps.Logger().Warn("hub order edit not applied: the owner could not be reached", zap.Int64("order_id", od.ID), zap.String("action", action), zap.Error(err))
	} else if err != nil {
		m.fail(err)
	}
}

// editLocked freezes and submits one edit of od; sent, when set, receives the frozen command.
func (m *TSOrderMgr) editLocked(od *ormo.InOutOrder, action string, sent func(*HubFrozenCommand)) error {
	frozen, err := m.freezeEditLocked(od, action, nil)
	if err != nil {
		return err
	}
	if sent != nil {
		sent(frozen)
	}
	return m.submitLocked(frozen)
}

// freezeEditLocked journals the command of an edit without sending it (m.mu held). stop, when given, is the stop
// loss of an OdInfoStopLoss edit instead of the one on the order.
func (m *TSOrderMgr) freezeEditLocked(od *ormo.InOutOrder, action string, stop *ormo.ExitTrigger) (*HubFrozenCommand, error) {
	_, b, err := m.strategy(od.Strategy)
	if err != nil {
		return nil, hubEditSkip(err)
	}
	lotID, ok := od.Info["shared_lot"].(string)
	if !ok {
		return nil, hubEditSkip(errors.New("biz: Hub edit missing lot"))
	}
	key := hubLotKey(b.ID, ledger.VirtualLotID(lotID))
	lot := m.Journal.Lots[key]
	if lot == nil {
		return nil, hubEditSkip(errors.New("biz: Hub edit lot is unmapped"))
	}
	var edit HubEdit
	var kind exacct.PendingCommandAction
	switch action {
	case ormo.OdActionLimitEnter:
		if od.Enter == nil || od.Enter.Price <= 0 {
			return nil, hubEditSkip(errors.New("biz: missing edited Hub entry price"))
		}
		kind, edit.Limit = exacct.PendingEditLimit, od.Enter.Price
	case ormo.OdActionLimitExit:
		if od.Exit == nil || od.Exit.Price <= 0 {
			return nil, hubEditSkip(errors.New("biz: missing edited Hub exit price"))
		}
		kind, edit.Limit = exacct.PendingEditExitLimit, od.Exit.Price
	case ormo.OdInfoStopLoss:
		kind, edit.StopLoss = exacct.PendingSetProtections, editedTrigger(od.GetStopLoss())
		if stop != nil { // of a review: held against looser stops merged into it
			edit.StopLoss = &HubEditTrigger{Price: stop.Price, Limit: stop.Limit, Rate: stop.Rate, Tag: stop.Tag,
				Floor: stop.Price, FloorRate: stop.Rate, Short: od.Short}
		}
	case ormo.OdInfoTakeProfit:
		if plan := m.Journal.Plans[key]; plan != nil && plan.Ladder != nil {
			// The ladder owns the lot's take-profit; a single-level edit would
			// silently replace the remaining rungs.
			m.Deps.Logger().Warn("take-profit edit rejected: the lot has a take-profit ladder", zap.Int64("order_id", od.ID))
			return nil, errTSEntryRejected
		}
		kind, edit.TakeProfit = exacct.PendingSetProtections, editedTrigger(od.GetTakeProfit())
	case ormo.OdActionTrailing:
		kind = exacct.PendingSetProtections
		edit.Trailing = &HubEditTrailing{od.GetInfoFloat64(ormo.OdInfoCallbackPct), od.GetInfoFloat64(ormo.OdInfoActivePrice)}
	default:
		return nil, hubEditSkip(fmt.Errorf("biz: unsupported Hub edit %s", action))
	}
	if kind == exacct.PendingSetProtections {
		if err := checkHubEdit(edit); err != nil {
			// Only this edit is refused; earlier unsent ones stay queued as they are.
			m.editFailedLocked(lot, od.ID, "", kind, &edit, nil, err)
			return nil, m.rejectedSaveLocked()
		}
	}
	// Changes of this kind that the owner has not accepted yet travel with the new command.
	prior := m.unsentEditsLocked(key, kind)
	merged := edit
	if n := len(prior); n > 0 {
		older := *prior[n-1].Edit // it carries every older one
		merged = older.then(edit)
		merged.Prior = &older
	}
	p, found, err := m.editDefinitionLocked(key)
	if err != nil {
		// The last fetched definition lets the edit be journaled and retried; an outdated one is refused and rebuilt.
		if p, found = m.Pending[key]; !found {
			if m.degraded(err) {
				return nil, hubEditSkip(err)
			}
			m.editFailedLocked(lot, od.ID, "", kind, &merged, nil, err)
			return nil, m.rejectedSaveLocked()
		}
	}
	if !found {
		// The entry itself may still be on its way: the edit follows it, on the revision the create will have.
		if p, found = m.unsentCreateLocked(key); !found {
			return nil, hubEditSkip(errors.New("biz: Hub edit pending definition missing"))
		}
	}
	command, err := m.editCommandLocked(lot, p, kind, merged)
	if err != nil {
		if m.degraded(err) {
			return nil, hubEditSkip(err)
		}
		m.editFailedLocked(lot, od.ID, "", kind, &merged, &p, err)
		return nil, m.rejectedSaveLocked()
	}
	// Allocated last, so a skipped edit never consumes a command identity.
	id, epoch, seq, err := m.nextLocked(b.ID)
	if err != nil {
		return nil, err
	}
	command.ID, command.StrategyEpoch, command.StrategySequence = id+hubFollowupEdit, epoch, seq
	for _, c := range prior {
		if !c.inflight {
			m.finishCommandLocked(c, false) // superseded: the new command carries its change
		}
	}
	// A new change has its own send attempts; those of the commands it replaces are not inherited.
	frozen := &HubFrozenCommand{Pending: command, OrderID: od.ID, Edit: &merged}
	m.Journal.Commands[string(b.ID)+"/edit/"+command.ID] = frozen
	if err = m.saveLocked(); err != nil {
		return nil, err
	}
	return frozen, nil
}

func (m *TSOrderMgr) rejectedSaveLocked() error {
	if err := m.saveLocked(); err != nil {
		return err
	}
	return errTSEntryRejected
}

func editedTrigger(t *ormo.TriggerState) *HubEditTrigger {
	if t == nil || t.ExitTrigger == nil {
		return &HubEditTrigger{}
	}
	return &HubEditTrigger{Price: t.Price, Limit: t.Limit, Rate: t.Rate, Tag: t.Tag}
}

// unsentEditsLocked lists the edits of a lot and kind the owner has not accepted or refused, oldest first.
func (m *TSOrderMgr) unsentEditsLocked(key string, kind exacct.PendingCommandAction) []*HubFrozenCommand {
	var out []*HubFrozenCommand
	for _, c := range m.Journal.Commands {
		if !c.Done && c.Edit != nil && c.Pending != nil && c.Pending.Action == kind && hubLotKey(c.Pending.Strategy, c.Pending.Lot) == key {
			out = append(out, c)
		}
	}
	sort.Slice(out, func(i, j int) bool { return hubCommandSequence(out[i]) < hubCommandSequence(out[j]) })
	return out
}

// editDefinitionLocked reads the owner's definition of a lot: its revision and the protections in force.
func (m *TSOrderMgr) editDefinitionLocked(key string) (ledger.PendingDefinition, bool, error) {
	definitions, err := m.Config.Client.PendingOrders(m.Ctx, m.Config.Account)
	if err != nil {
		return ledger.PendingDefinition{}, false, err
	}
	for _, d := range definitions {
		if hubLotKey(d.Order.Strategy, d.Order.Lot) == key {
			return d, true, nil
		}
	}
	return ledger.PendingDefinition{}, false, nil
}

// unsentCreateLocked is the definition a lot will have once its still unsent entry is accepted.
func (m *TSOrderMgr) unsentCreateLocked(key string) (ledger.PendingDefinition, bool) {
	for _, c := range m.Journal.Commands {
		if !c.Done && c.Pending != nil && c.Pending.Create != nil && hubLotKey(c.Pending.Strategy, c.Pending.Lot) == key {
			d := ledger.PendingDefinition{Specs: c.Pending.Create.Protections, CommandRevision: 1}
			d.Order.Entry.Conditions = c.Pending.Create.Conditions
			return d, true
		}
	}
	return ledger.PendingDefinition{}, false
}

// editCommandLocked builds the command (without identity) that applies edit on top of the owner's definition p.
// What the edit does not set is taken from p, never from an older copy held by the robot.
func (m *TSOrderMgr) editCommandLocked(lot *HubProjectedLot, p ledger.PendingDefinition, kind exacct.PendingCommandAction, edit HubEdit) (*exacct.PendingCommand, error) {
	strategy, lotID := lot.Record.Strategy, lot.Record.Lot
	command := &exacct.PendingCommand{Strategy: strategy, Lot: lotID, ExpectedRevision: p.CommandRevision, Action: kind}
	var payload TimeSeriesEntryPayload
	if err := json.Unmarshal(lot.Record.Metadata.Payload, &payload); err != nil {
		return nil, err
	}
	plan := m.Journal.Plans[hubLotKey(strategy, lotID)]
	ladder := plan != nil && plan.Ladder != nil
	req := &payload.Request
	for _, s := range p.Specs {
		level, limit, rate := s.Level.InexactFloat64(), s.Limit.InexactFloat64(), s.Rate.InexactFloat64()
		switch s.Kind {
		case ledger.StopLossProtection:
			req.StopLoss, req.StopLossVal, req.StopLossLimit, req.StopLossRate = level, s.Distance.InexactFloat64(), limit, rate
		case ledger.TakeProfitProtection:
			if !ladder { // the rung in force is not the lot's single take-profit
				req.TakeProfit, req.TakeProfitVal, req.TakeProfitLimit, req.TakeProfitRate = level, s.Distance.InexactFloat64(), limit, rate
			}
		case ledger.TrailingProtection:
			req.CallbackPct, req.ActivationPrice = s.TrailingPercent.InexactFloat64(), s.ActivationPrice.InexactFloat64()
		}
	}
	if t := edit.StopLoss; t != nil {
		req.StopLossVal = 0
		req.StopLoss, req.StopLossLimit, req.StopLossRate, req.StopLossTag = t.Price, t.Limit, t.Rate, t.Tag
	}
	if t := edit.TakeProfit; t != nil {
		req.TakeProfitVal = 0
		req.TakeProfit, req.TakeProfitLimit, req.TakeProfitRate, req.TakeProfitTag = t.Price, t.Limit, t.Rate, t.Tag
	}
	if t := edit.Trailing; t != nil {
		req.CallbackPct, req.ActivationPrice = t.CallbackPct, t.ActivationPrice
	}
	tick := m.Config.Bridge.Instruments[lot.Record.Metadata.Symbol].PriceTick
	switch kind {
	case exacct.PendingEditLimit:
		command.Limit = dnum.NewFromFloat(roundToTick(edit.Limit, tick))
		req.Limit = edit.Limit
	case exacct.PendingEditExitLimit:
		command.Limit = dnum.NewFromFloat(roundToTick(edit.Limit, tick))
	}
	if err := validateRequestNumbers(req); err != nil {
		return nil, err
	}
	if kind == exacct.PendingSetProtections {
		// Order prices (protection limits) sit on the tick like the entry path's;
		// trigger levels are thresholds and stay as given.
		req.StopLossLimit = roundToTick(req.StopLossLimit, tick)
		req.TakeProfitLimit = roundToTick(req.TakeProfitLimit, tick)
		command.Protections = protectionSpecs(*req)
		for i, s := range command.Protections {
			edited := s.Kind == ledger.StopLossProtection && edit.StopLoss != nil ||
				s.Kind == ledger.TakeProfitProtection && edit.TakeProfit != nil ||
				s.Kind == ledger.TrailingProtection && edit.Trailing != nil
			if held := slices.IndexFunc(p.Specs, func(h ledger.PositionProtection) bool { return h.Kind == s.Kind }); held >= 0 && !edited {
				command.Protections[i] = p.Specs[held]
			}
		}
		if ladder {
			// set_protections replaces the whole set: keep the ladder's active
			// rung (never the single TakeProfit fields) and settle a finished
			// rung first so it is not re-armed.
			snap, err := m.Config.Client.Snapshot(m.Ctx, m.Config.Account)
			if err != nil {
				return nil, err
			}
			var held int64
			for _, l := range snap.Lots {
				if l.Strategy == strategy && l.ID == lotID {
					held = l.SignedSteps
				}
			}
			next, _ := m.LadderStep(*plan.Ladder, lot, p, held)
			command.Protections = m.ladderSpecs(next, command.Protections, nil, m.lotAverage(lot))
			// BEPending is deliberately kept: the owner may refuse this command,
			// so ladderStep clears it once the owner's stop is tight.
			*plan.Ladder = next
		}
	}
	metadata := lot.Record.Metadata
	var err error
	if metadata.Payload, err = json.Marshal(payload); err != nil {
		return nil, err
	}
	command.Metadata = &metadata
	return command, nil
}

// finishEditLocked handles a send of an edit command the owner did not accept (m.mu held). A definite refusal is
// final. A command built on an outdated state (lot revision moved, or a later sequence of the strategy already
// accepted) is rebuilt; anything else is offered again up to hubEditAttempts times. Whatever is given up is
// reported, unless a newer edit already carries it.
func (m *TSOrderMgr) finishEditLocked(command *HubFrozenCommand, cause error) error {
	c := command.Pending
	key := hubLotKey(c.Strategy, c.Lot)
	code, refused := exacct.RejectionCode(cause)
	// a lost Hub did not see the edit: it waits for the registration and uses up no attempt
	if !errors.Is(cause, exacct.ErrHubUnavailable) {
		command.Attempts++
	}
	if command.Edit != nil {
		for _, later := range m.unsentEditsLocked(key, c.Action) {
			if later.Pending.StrategySequence > c.StrategySequence {
				m.finishCommandLocked(command, true)
				return m.rejectedSaveLocked()
			}
		}
	}
	p, found, readErr := m.editDefinitionLocked(key)
	if readErr == nil && !found {
		m.finishCommandLocked(command, true)
		m.Deps.Logger().Warn("hub order edit not applied: the lot is gone", zap.Int64("order_id", command.OrderID), zap.String("lot", string(c.Lot)), zap.Error(cause))
		return m.rejectedSaveLocked()
	}
	lot := m.Journal.Lots[key]
	w := m.Journal.Writers[c.Strategy]
	outdated := readErr == nil && !refused && (p.CommandRevision != c.ExpectedRevision ||
		c.StrategySequence < m.acceptedSeq[c.Strategy] || w != nil && c.StrategyEpoch != w.Lease.Epoch)
	if outdated && command.Edit != nil && lot != nil && command.Edit.Rebuilds < hubEditRebuilds {
		edit := *command.Edit
		edit.Rebuilds++
		next, err := m.editCommandLocked(lot, p, c.Action, edit)
		if err == nil {
			m.Deps.Logger().Info("hub order edit rebuilt on the current state", zap.Int64("order_id", command.OrderID), zap.String("lot", string(c.Lot)), zap.Int("rebuild", edit.Rebuilds))
			return m.replaceEditLocked(command, next, &edit)
		}
		cause = err
		outdated = false
		refused = true
	}
	if refused || outdated || command.Attempts >= hubEditAttempts {
		m.finishCommandLocked(command, true)
		var held *ledger.PendingDefinition
		if readErr == nil {
			held = &p
		}
		failure := fmt.Errorf("%s after %d attempts: %w", cmp.Or(code, "not accepted"), command.Attempts, cause)
		if e := command.Edit; e != nil && e.Prior != nil && lot != nil {
			base, ok := p, readErr == nil
			if !ok {
				base, ok = m.Pending[key]
			}
			if ok {
				// Give up only the newest change and send the older ones without it.
				older := *e.Prior
				older.Rebuilds = 0
				if next, err := m.editCommandLocked(lot, base, c.Action, older); err == nil {
					if dropped := e.beyond(older); dropped != (HubEdit{}) {
						m.editFailedLocked(lot, command.OrderID, c.ID, c.Action, &dropped, held, failure)
					}
					return m.replaceEditLocked(command, next, &older)
				}
			}
		}
		m.editFailedLocked(lot, command.OrderID, c.ID, c.Action, command.Edit, held, failure)
		return m.rejectedSaveLocked()
	}
	if err := m.saveLocked(); err != nil {
		return err
	}
	return fmt.Errorf("%w: %v", errHubEditUnconfirmed, cause)
}

// replaceEditLocked finishes an edit command and freezes and sends next in its place (m.mu held).
func (m *TSOrderMgr) replaceEditLocked(command *HubFrozenCommand, next *exacct.PendingCommand, edit *HubEdit) error {
	strategy := command.Pending.Strategy
	id, epoch, seq, err := m.nextSeqLocked(strategy, false)
	if err != nil {
		return err
	}
	next.ID, next.StrategyEpoch, next.StrategySequence = id+hubFollowupEdit, epoch, seq
	m.finishCommandLocked(command, true)
	frozen := &HubFrozenCommand{Pending: next, OrderID: command.OrderID, Edit: edit}
	command.replacedBy = frozen
	m.Journal.Commands[string(strategy)+"/edit/"+next.ID] = frozen
	if err = m.saveLocked(); err != nil {
		return err
	}
	if !m.sendReady {
		return errTSEntryRejected // ResumeCommands offers it in sequence order
	}
	return m.submitLocked(frozen)
}

// hubEditFailure is an edit that was given up, waiting to be reported to the strategy.
type hubEditFailure struct {
	OrderID int64
	Code    string
}

// editFailedLocked logs a change that is not in force and queues its report (the caller persists the journal). The
// report is delivered after the projection has rebuilt the order view from the account (reportEditFailures).
func (m *TSOrderMgr) editFailedLocked(lot *HubProjectedLot, orderID int64, commandID string, kind exacct.PendingCommandAction, edit *HubEdit, p *ledger.PendingDefinition, cause error) {
	code := exacct.RejectOrderEditNotApplied
	if kind == exacct.PendingSetProtections {
		code = exacct.RejectProtectionNotApplied
	}
	var wanted []string
	if edit != nil {
		if t := edit.StopLoss; t != nil && !holdsTrigger(p, ledger.StopLossProtection, *t) {
			wanted = append(wanted, fmt.Sprintf("stop_loss=%g", t.Price))
		}
		if t := edit.TakeProfit; t != nil && !holdsTrigger(p, ledger.TakeProfitProtection, *t) {
			wanted = append(wanted, fmt.Sprintf("take_profit=%g", t.Price))
		}
		if t := edit.Trailing; t != nil {
			wanted = append(wanted, fmt.Sprintf("trailing=%g%%", t.CallbackPct))
		}
		if edit.Limit != 0 {
			wanted = append(wanted, fmt.Sprintf("limit=%g", edit.Limit))
		}
	}
	fields := []zap.Field{zap.Int64("order_id", orderID), zap.String("command", commandID), zap.String("action", string(kind)),
		zap.String("reason", code), zap.String("not_in_force", strings.Join(wanted, " ")), zap.Error(cause)}
	if lot != nil {
		md := lot.Record.Metadata
		fields = append(fields, zap.String("symbol", md.Symbol), zap.String("strategy", md.StrategyName), zap.String("lot", string(lot.Record.Lot)))
	}
	if p != nil {
		var held []string
		for _, s := range p.Specs {
			switch {
			case s.Kind == ledger.TrailingProtection && s.TrailingPercent.IsPositive():
				held = append(held, "trailing="+s.TrailingPercent.String()+"%")
			case s.Level.IsPositive():
				held = append(held, string(s.Kind)+"="+s.Level.String())
			case s.Distance.IsPositive():
				held = append(held, string(s.Kind)+"_distance="+s.Distance.String())
			}
		}
		if p.Order.Entry.Conditions.Limit.IsPositive() {
			held = append(held, "entry_limit="+p.Order.Entry.Conditions.Limit.String())
		}
		fields = append(fields, zap.String("account_holds", strings.Join(held, " ")))
	}
	m.Deps.Logger().Error("hub: an order edit was NOT applied; the change is not in force at the account", fields...)
	m.Journal.EditFailures = append(m.Journal.EditFailures, hubEditFailure{orderID, code})
	// the bot condition and the strategy's stop-change subscribers (ts_edit_retry.go)
	for _, action := range editedActions(kind, edit) {
		m.editFailed(orderID, action, cause)
	}
}

// editedActions are the stop and take-profit edits a set_protections command carries; one made by the manager
// itself counts as a stop-loss change.
func editedActions(kind exacct.PendingCommandAction, edit *HubEdit) []string {
	if kind != exacct.PendingSetProtections {
		return nil
	}
	var actions []string
	if edit != nil {
		if edit.StopLoss != nil {
			actions = append(actions, ormo.OdInfoStopLoss)
		}
		if edit.TakeProfit != nil {
			actions = append(actions, ormo.OdInfoTakeProfit)
		}
		if edit.Trailing != nil {
			actions = append(actions, ormo.OdActionTrailing)
		}
	}
	if len(actions) == 0 {
		actions = []string{ormo.OdInfoStopLoss}
	}
	return actions
}

// holdsTrigger reports whether the account is known to hold t already.
func holdsTrigger(p *ledger.PendingDefinition, kind ledger.ProtectionKind, t HubEditTrigger) bool {
	if p == nil {
		return false
	}
	var held ledger.PositionProtection
	if i := slices.IndexFunc(p.Specs, func(s ledger.PositionProtection) bool { return s.Kind == kind }); i >= 0 {
		held = p.Specs[i]
	}
	return held.Distance.IsZero() && held.Level.InexactFloat64() == t.Price && held.Limit.InexactFloat64() == t.Limit && held.Rate.InexactFloat64() == t.Rate
}

// reportEditFailures tells the strategies which edits were given up. It runs after a projection, outside m.mu, so
// the order it hands over shows what the account holds.
func (m *TSOrderMgr) reportEditFailures() error {
	for {
		m.Mu.LockClean()
		if !m.started || len(m.Journal.EditFailures) == 0 { // strategies are bound once the manager is started
			m.Mu.Unlock()
			return nil
		}
		f := m.Journal.EditFailures[0]
		m.Mu.Unlock()
		if od := m.Order(f.OrderID); od != nil {
			if m.Deps.Strategies != nil {
				m.Deps.Strategies.NotifyOrderRejected(m.Deps.DefaultAccount, od, f.Code, false)
			}
			notify.SendMap(m.Ctx, m.Deps.Notifications, map[string]any{"type": notify.MsgTypeException, "status": f.Code,
				"account": m.Deps.DefaultAccount,
				"text":    fmt.Sprintf("an order edit was not applied and is not in force: %s (%s, order %d): %s", od.Symbol, od.Strategy, od.ID, f.Code)})
		}
		m.Mu.Lock()
		m.Journal.EditFailures = m.Journal.EditFailures[1:]
		err := m.saveLocked()
		m.Mu.Unlock()
		if err != nil {
			return err
		}
	}
}
