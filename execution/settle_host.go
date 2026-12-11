package execution

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// SettleHost drives the time-dependent side of ONE execution account's ledger: the day rolls and settlements of
// its rule-bound instruments (SettleEmitter -> Store.ApplyBookEvent) and the market state its paper
// venue matches against (price band, status, calendar session). It owns no account state: every event goes
// through apply, which runs in the account's serial section (ledgerSink).
//
// It is fed by a clock (Tick) and, where the host has bar rows, by ObserveBar. Plain instruments have no rules
// to settle by and are not tracked.
type SettleHost struct {
	mu      sync.Mutex
	emitter *SettleEmitter
	units   map[string]Instrument         // by instrument id
	symbols map[string]string             // venue symbol -> instrument id
	cals    map[string]*calendar.Calendar // by instrument id; nil = always open
	paper   *PaperAdapter
	apply   func(BookEvent) error
	source  SettleSource
	corp    CorpEventSource
	resumed bool
	// Untracked lists the rule-bound instruments whose calendar the host could not resolve: their day rolls
	// are not emitted.
	Untracked []string
}

// NewSettleHost tracks the rule-bound instruments of an account. calendars resolves an instrument's calendar id
// (nil, or false for an unknown id: only instruments on the always-open calendar are tracked); paper is the
// account's simulated venue (nil for a real one).
func NewSettleHost(units []BanexgInstrument, calendars func(id string) (*calendar.Calendar, bool), paper *PaperAdapter, apply func(BookEvent) error) *SettleHost {
	h := &SettleHost{emitter: NewSettleEmitter(), units: map[string]Instrument{}, symbols: map[string]string{}, cals: map[string]*calendar.Calendar{}, paper: paper, apply: apply}
	for _, unit := range units {
		inst := unit.Instrument
		if !inst.RuleBound() || inst.Rules == nil {
			continue
		}
		var cal *calendar.Calendar
		if inst.Calendar != "" && inst.Calendar != calendar.FullDayID {
			found := false
			if calendars != nil {
				cal, found = calendars(inst.Calendar)
			}
			if !found || cal == nil {
				h.Untracked = append(h.Untracked, inst.ID)
				continue
			}
		}
		h.units[inst.ID], h.symbols[unit.Symbol], h.cals[inst.ID] = inst, inst.ID, cal
		h.emitter.Track(SettleInstrument{ID: inst.ID, CalendarID: inst.Calendar, Calendar: cal, Rules: inst.Rules, ExpiryMS: inst.ExpiryMS,
			Bond: inst.Bond, Option: inst.Option})
	}
	h.emitter.Skipped = func(kind EventKind, instrument string, atMS int64, reason string) {
		log.Warn("ledger settlement event skipped", zap.String("kind", string(kind)), zap.String("instrument", instrument), zap.Int64("at", atMS), zap.String("reason", reason))
	}
	return h
}

// SettleState is what a ledger persists of the settlement schedule: the last trading day rolled per calendar and
// the declared, unpaid receivables with their pay times.
type SettleState struct {
	Days        map[string]int32
	Receivables []Receivable
}

// SettleSource reads the persisted SettleState of the account's ledger (Store.SettleState,
// PaperAdapter.SettleState).
type SettleSource func() (SettleState, error)

// StoreSettleSource is the SettleSource over an account's Store, reached through the account's serial section
// (withStore runs fn with the Store inside it).
func StoreSettleSource(ctx context.Context, withStore func(fn func(*Store) error) error) SettleSource {
	return func() (SettleState, error) {
		var state SettleState
		err := withStore(func(s *Store) error {
			var err error
			state, err = s.SettleState(ctx)
			return err
		})
		return state, err
	}
}

// SetCorpSource gives the host the corporate actions the data layer holds (the corp_action store). When the host
// resumes (SetSource) it loads the actions whose ex time lies between the start of the ledger's last rolled
// trading day and now, so that an ex-date that passed while the process was stopped is declared (dividend) or
// restated (split, rights) after the restart. Identities make a repeat harmless: an action the previous process
// applied is absorbed by the ledger, and a repeat whose content differs (a split's fraction price) is ignored as
// already applied. It has no effect without SetSource.
func (h *SettleHost) SetCorpSource(src CorpEventSource) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.corp = src
}

// SetSource makes the host resume from the ledger: before its first tick it reads the source and continues the
// day rolls after the last rolled day of each calendar, and schedules the payment of every declared receivable
// at its pay time. Without it a restarted host knows nothing of what the previous process scheduled: a dividend
// declared before the restart would never be paid. A source that fails holds the ticks until it answers
// (events are never emitted from a guessed state).
func (h *SettleHost) SetSource(source SettleSource) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.source, h.resumed = source, false
}

// resumeLocked applies the ledger's settlement state once.
func (h *SettleHost) resumeLocked(nowMS int64) error {
	if h.source == nil || h.resumed {
		return nil
	}
	state, err := h.source()
	if err != nil {
		return err
	}
	since := int64(0) // start of the earliest last-rolled day of the tracked calendars
	for calendarID, day := range state.Days {
		h.emitter.SetRolledAt(calendarID, day, nowMS)
		if c := h.emitter.cals[calendarID]; c != nil && c.day == day {
			if start := c.midnight(day); since == 0 || start < since {
				since = start
			}
		}
	}
	if h.corp != nil && since > 0 && since < nowMS {
		if err := h.emitter.LoadCorpActions(h.corp, since-1, nowMS); err != nil {
			return err
		}
	}
	for _, r := range state.Receivables {
		if r.Amount.IsZero() || !h.emitter.Tracked(r.Instrument) {
			continue
		}
		if r.PayAtMS <= 0 {
			log.Warn("ledger receivable has no pay time and is not scheduled for payment", zap.String("event", r.ID), zap.String("instrument", r.Instrument))
			continue
		}
		// the identity differs from the feed's divpay event on purpose: whichever pays first wins and the other
		// finds nothing receivable
		h.emitter.Schedule(BookEvent{ID: "paydue:" + r.ID, Kind: EventDividendPay, AtMS: r.PayAtMS, Instrument: r.Instrument, Ref: r.ID})
	}
	h.resumed = true
	return nil
}

// Tracked reports how many instruments the host settles.
func (h *SettleHost) Tracked() int { return len(h.units) }

// SetDelist sets the delisting time of a tracked venue symbol: a delist event is scheduled at delistMS and cashes
// the holding out at the last observed close (nothing when the account holds none). delistMS <= 0 or an untracked
// symbol is ignored. The event identity is per instrument, so the first scheduled time is the one that applies.
func (h *SettleHost) SetDelist(symbol string, delistMS int64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if id, ok := h.symbols[symbol]; ok && delistMS > 0 {
		h.emitter.SetDelist(id, delistMS)
	}
}

// ScheduleCorpActions schedules corporate actions of a tracked venue symbol (a push feed of ex-date events, see
// SettleEmitter.AddCorpAction). build receives the instrument id and the last observed close (0 when none) and
// returns the actions at their ex times; they are applied by the next Tick or ObserveBar. An untracked symbol is
// ignored.
func (h *SettleHost) ScheduleCorpActions(symbol string, build func(instrument string, lastClose float64) []CorpAction) {
	h.mu.Lock()
	defer h.mu.Unlock()
	id, ok := h.symbols[symbol]
	if !ok || build == nil {
		return
	}
	for _, a := range build(id, h.emitter.LastPrice(id)) {
		a.Instrument = id
		h.emitter.AddCorpAction(a)
	}
}

// ObserveBar feeds one closed bar row of a venue symbol: the settlement and last prices for the emitter, and for
// a paper venue the day's price band (limit_up / limit_down columns), the instrument status column and the
// calendar session at the bar's end. Events due at the bar's end are then applied.
func (h *SettleHost) ObserveBar(symbol string, endMS int64, values map[string]any) error {
	h.mu.Lock()
	id, ok := h.symbols[symbol]
	if !ok {
		h.mu.Unlock()
		return nil
	}
	if err := h.resumeLocked(endMS); err != nil {
		h.mu.Unlock()
		return err
	}
	h.emitter.ObserveBar(id, endMS, values)
	cal, paper := h.cals[id], h.paper
	h.mu.Unlock()
	if paper != nil {
		state := MarketState{}
		state.LimitUp, state.LimitDown = BarLimits(values)
		if status, isText := values["status"].(string); isText {
			state.Status = status
		}
		if err := paper.SetMarketState(id, state.SessionState(cal, endMS)); err != nil {
			return err
		}
	}
	return h.Tick(endMS)
}

// Tick applies every ledger event due at or before nowMS, in time order. An event the instrument's rules do not
// have (ErrNotApplicable) is not an error. A failing event stays due and is emitted again by the next
// tick: event identities make that idempotent.
func (h *SettleHost) Tick(nowMS int64) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.units) == 0 || h.apply == nil {
		return nil
	}
	if err := h.resumeLocked(nowMS); err != nil {
		return err
	}
	return h.emitter.Advance(nowMS, func(event BookEvent) error {
		err := h.apply(event)
		if errors.Is(err, ErrEventReused) && (event.Kind == EventSplit || event.Kind == EventRights || event.Kind == EventDividend) {
			// a corporate action the ledger applied before, re-derived with a different fill price: it is done
			log.Warn("ledger corporate action was applied before with other content; kept", zap.String("event", event.ID))
			return nil
		}
		if err != nil && !errors.Is(err, ErrNotApplicable) {
			return err
		}
		return nil
	})
}

// Run ticks the host on the wall clock until ctx ends. A failed tick is logged and retried: a settlement that
// cannot be applied never stops the account.
func (h *SettleHost) Run(ctx context.Context, every time.Duration) {
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		if err := h.Tick(time.Now().UnixMilli()); err != nil && ctx.Err() == nil {
			log.Warn("ledger settlement tick failed; it is retried", zap.Error(err))
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
