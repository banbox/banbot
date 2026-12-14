package account

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// SettleSource reads the persisted SettleState of the account's ledger (Store.SettleState,
// PaperAdapter.SettleState).
type SettleSource func() (store.SettleState, error)

// SettleWarning is a typed condition of the settlement schedule that needs an operator but does not stop the
// events (SettleHealth.Warnings): a receivable declared before pay times were kept, whose pay date neither the
// corporate-action store nor the instrument's schedule knows, is never paid by the host.
type SettleWarning struct {
	Code       string
	Event      string // the declaring event (the receivable)
	Instrument string
	Currency   string
	Amount     dnum.Dec
	Reason     string
}

func (w SettleWarning) Error() string {
	return "execution: " + w.Code + ": receivable " + w.Event + " of " + w.Instrument + " is not scheduled for payment: " + w.Reason
}

// SettleUnit is one instrument an account's SettleHost tracks, under the symbol the venue and the bars use.
type SettleUnit struct {
	Symbol     string
	Instrument ledger.Instrument
}

// MarketStateSink receives the per-instrument market state (price band, status, session) a paper venue matches
// against. *venue.PaperAdapter implements it; a real venue has none (nil).
type MarketStateSink interface {
	SetMarketState(ctx context.Context, instrument string, state ledger.MarketState) error
}

// SoftMarketState makes a failing market-state delivery to the sink a logged warning (the next bar sends the state
// again) instead of an error of ObserveBar. For a sink behind a Hub port.
func (h *SettleHost) SoftMarketState() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.marketSoft = true
}

// Emitter exposes the settlement emitter for diagnostics and tests.
func (h *SettleHost) Emitter() *ledger.SettleEmitter { return h.emitter }

// SettleHost drives the time-dependent side of ONE execution account's ledger: the day rolls and settlements of
// its rule-bound instruments (SettleEmitter -> Store.ApplyBookEvent) and the market state its paper
// venue matches against (price band, status, calendar session). It owns no account state: every event goes
// through apply, which runs in the account's serial section (ledgerSink).
//
// It is fed by a clock (Tick) and, where the host has bar rows, by ObserveBar. Plain instruments have no rules
// to settle by and are not tracked.
type SettleHost struct {
	mu      sync.Mutex
	emitter *ledger.SettleEmitter
	units   map[string]ledger.Instrument  // by instrument id
	symbols map[string]string             // venue symbol -> instrument id
	cals    map[string]*calendar.Calendar // by instrument id; nil = always open
	paper   MarketStateSink
	// marketSoft makes a failing market-state delivery a warning instead of a failed bar (a paper venue behind a
	// Hub port: the strategy keeps running, the state is sent again with the next bar); marketSent is the last
	// state handed to the sink per instrument, so an unchanged state is not delivered (and journaled) again.
	marketSoft bool
	marketSent map[string]ledger.MarketState
	marketDown bool // a delivery failed and none has succeeded since (one warning per streak)
	apply      func(ledger.BookEvent) error
	source     SettleSource
	corp       ledger.CorpEventSource
	resumed    bool
	// lastMS is the latest time the host was ticked with; lag is subtracted from every tick (SetLag); health is
	// the delivery state (Health).
	lastMS int64
	lag    int64
	health SettleHealth
	// warnings are the receivables the host could not schedule for payment (Health().Warnings); they survive
	// a recovered delivery failure.
	warnings []SettleWarning
	// Untracked lists the rule-bound instruments whose calendar the host could not resolve: their day rolls
	// are not emitted.
	Untracked []string
	// Clock stamps delivery failures and drives Run (nil: the wall clock).
	Clock Clock
}

// NewSettleHost tracks the rule-bound instruments of an  calendars resolves an instrument's calendar id
// (nil, or false for an unknown id: only instruments on the always-open calendar are tracked); paper is the
// account's simulated venue (nil for a real one).
func NewSettleHost(units []SettleUnit, calendars func(id string) (*calendar.Calendar, bool), paper MarketStateSink, apply func(ledger.BookEvent) error) *SettleHost {
	h := &SettleHost{emitter: ledger.NewSettleEmitter(), units: map[string]ledger.Instrument{}, symbols: map[string]string{}, cals: map[string]*calendar.Calendar{}, paper: paper, apply: apply}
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
		h.emitter.Track(ledger.SettleInstrument{ID: inst.ID, CalendarID: inst.Calendar, Calendar: cal, Rules: inst.Rules, ExpiryMS: inst.ExpiryMS,
			Bond: inst.Bond, Option: inst.Option})
	}
	h.emitter.Skipped = func(kind ledger.EventKind, instrument string, atMS int64, reason string) {
		log.Warn("ledger settlement event skipped", zap.String("kind", string(kind)), zap.String("instrument", instrument), zap.Int64("at", atMS), zap.String("reason", reason))
	}
	return h
}

// StoreSettleSource is the SettleSource over an account's Store, reached through the account's serial section
// (withStore runs fn with the Store inside it).
func StoreSettleSource(ctx context.Context, withStore func(fn func(*store.Store) error) error) SettleSource {
	return func() (store.SettleState, error) {
		var state store.SettleState
		err := withStore(func(s *store.Store) error {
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
func (h *SettleHost) SetCorpSource(src ledger.CorpEventSource) {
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
	h.warnings = nil
	for calendarID, day := range state.Days {
		h.emitter.SetRolledAt(calendarID, day, nowMS)
		if c := h.emitter.Cals[calendarID]; c != nil && c.Day == day {
			if start := c.Midnight(day); since == 0 || start < since {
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
			// declared before the pay time was kept: the pay date comes from the corporate-action store (or the
			// bond's own coupon schedule), never from a guess; what cannot be resolved stays visible
			payMS, reason, err := h.resolvePayTime(r)
			if err != nil {
				return err
			}
			if payMS <= 0 {
				warning := SettleWarning{Code: SettleWarnReceivableNoPayTime, Event: r.ID, Instrument: r.Instrument, Currency: r.Currency, Amount: r.Amount, Reason: reason}
				h.warnings = append(h.warnings, warning)
				log.Warn("ledger receivable has no pay time and is NOT scheduled for payment: it stays unpaid until its pay date is known",
					zap.String("code", warning.Code), zap.String("event", r.ID), zap.String("instrument", r.Instrument), zap.String("amount", r.Amount.String()), zap.String("reason", reason))
				continue
			}
			log.Info("ledger receivable without pay time resolved", zap.String("event", r.ID), zap.String("instrument", r.Instrument), zap.Int64("pay_at", payMS))
			r.PayAtMS = payMS
		}
		// the identity differs from the feed's divpay event on purpose: whichever pays first wins and the other
		// finds nothing receivable
		kind := ledger.EventDividendPay
		if si := h.emitter.Insts[r.Instrument]; si != nil && si.Bond != nil {
			kind = ledger.EventCouponPay // a bond's receivable is its coupon: the Store attributes it to the record-date holders
		}
		h.emitter.Schedule(ledger.BookEvent{ID: "paydue:" + r.ID, Kind: kind, AtMS: r.PayAtMS, Instrument: r.Instrument, Ref: r.ID})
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
func (h *SettleHost) ScheduleCorpActions(symbol string, build func(instrument string, lastClose float64) []ledger.CorpAction) {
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

// ObserveFunding schedules the funding settlement of a tracked venue symbol's perpetual at atMS (see
// SettleEmitter.ObserveFunding); it is applied by the next Tick or ObserveBar. An untracked symbol is ignored.
func (h *SettleHost) ObserveFunding(symbol string, atMS int64, rate, mark float64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if id, ok := h.symbols[symbol]; ok {
		h.emitter.ObserveFunding(id, atMS, rate, mark)
	}
}

// ObserveBar feeds one closed bar row of a venue symbol: the settlement and last prices for the emitter, and for
// a paper venue the day's price band (limit_up / limit_down columns), the instrument status column and the
// calendar session at the bar's end (set under ctx). Events due at the bar's end are then applied.
func (h *SettleHost) ObserveBar(ctx context.Context, symbol string, endMS int64, values map[string]any) error {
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
	cal, paper, inst := h.cals[id], h.paper, h.units[id]
	h.mu.Unlock()
	if paper != nil {
		state := ledger.MarketState{}
		state.LimitUp, state.LimitDown = ledger.BarBand(inst, values)
		if status, isText := values["status"].(string); isText {
			state.Status = status
		}
		if err := h.sendMarket(ctx, paper, id, state.SessionState(cal, endMS)); err != nil {
			return err
		}
	}
	return h.Tick(endMS)
}

// sendMarket hands a changed market state to the paper sink.
func (h *SettleHost) sendMarket(ctx context.Context, paper MarketStateSink, id string, state ledger.MarketState) error {
	h.mu.Lock()
	last, sent := h.marketSent[id]
	soft := h.marketSoft
	h.mu.Unlock()
	if sent && last == state {
		return nil
	}
	if err := paper.SetMarketState(ctx, id, state); err != nil {
		if !soft || ctx.Err() != nil {
			return err
		}
		h.mu.Lock()
		first := !h.marketDown
		h.marketDown = true
		h.mu.Unlock()
		if first {
			log.Warn("paper market state (price band, status, session) cannot be delivered to the account; fills are not guarded by it until a later bar delivers it",
				zap.String("instrument", id), zap.Error(err))
		}
		return nil
	}
	h.mu.Lock()
	if h.marketSent == nil {
		h.marketSent = map[string]ledger.MarketState{}
	}
	h.marketSent[id] = state
	h.marketDown = false
	h.mu.Unlock()
	return nil
}

// SettleTickBudget bounds the events one tick delivers: a host that was stopped for a long time (or whose
// account was unreachable) catches up over several ticks, in order, instead of in one unbounded call.
const SettleTickBudget = 2000

var errTickBudget = errors.New("execution: settle tick budget reached")

// SetLag makes every tick act lagMS earlier than the time it is given. The Hub's own clock host uses it as a
// fallback behind the emitters that have bars (prices for the daily marks): they lead, the clock only fills in.
func (h *SettleHost) SetLag(lagMS int64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.lag = max(lagMS, 0)
}

// Health reports whether events are due but cannot be delivered to the ledger.
func (h *SettleHost) Health() SettleHealth {
	h.mu.Lock()
	defer h.mu.Unlock()
	health := h.health
	health.Warnings = append([]SettleWarning(nil), h.warnings...)
	return health
}

// fail records a delivery failure (h.mu held) and says so in the log on the first one of a streak.
func (h *SettleHost) fail(event ledger.BookEvent, err error) {
	hl := &h.health
	first := !hl.Degraded
	if first || hl.Event != event.ID {
		if first {
			hl.Since, hl.Failures = h.Clock.NowMS(), 0
		}
		hl.Event, hl.Kind, hl.AtMS = event.ID, event.Kind, event.AtMS
	}
	hl.Degraded, hl.Cause = true, err.Error()
	hl.Failures++
	if first {
		log.Error("ledger settlement event cannot be delivered to the account; it stays due and is retried, the ledger lacks it until then",
			zap.Error(&SettleDeliveryError{Event: event.ID, Kind: event.Kind, AtMS: event.AtMS, Attempts: 1, Since: hl.Since, Err: err}))
	}
}

// recovered clears the degraded state (h.mu held).
func (h *SettleHost) recovered() {
	if h.health.Degraded {
		log.Info("ledger settlement events reach the account again", zap.String("event", h.health.Event), zap.Int("failed_attempts", h.health.Failures))
	}
	h.health = SettleHealth{}
}

// Tick applies every ledger event due at or before nowMS, in time order. An event the instrument's rules do not
// have (ErrNotApplicable) is not an error. A failing event stays due and is emitted again by the next
// tick: event identities make that idempotent. A tick delivers at most SettleTickBudget events; the rest stays
// due (Health().Backlog) and the next tick continues in order.
func (h *SettleHost) Tick(nowMS int64) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.units) == 0 || h.apply == nil {
		return nil
	}
	h.lastMS = max(h.lastMS, nowMS)
	nowMS -= h.lag
	if err := h.resumeLocked(nowMS); err != nil {
		h.fail(ledger.BookEvent{ID: "resume", Kind: "Resume"}, err)
		return err
	}
	budget := SettleTickBudget
	err := h.emitter.Advance(nowMS, func(event ledger.BookEvent) error {
		if budget--; budget < 0 {
			return errTickBudget
		}
		err := h.apply(event)
		if errors.Is(err, ledger.ErrEventReused) && (event.Kind == ledger.EventSplit || event.Kind == ledger.EventRights || event.Kind == ledger.EventDividend || venueFactKind(event.Kind)) {
			// an event the ledger applied before, re-derived with a different fill price or, for a terminal or
			// coupon event, already booked from the venue's report of it (the venue's fact wins): it is done
			log.Warn("ledger corporate action was applied before with other content; kept", zap.String("event", event.ID))
			return nil
		}
		if err != nil && !errors.Is(err, ledger.ErrNotApplicable) {
			h.fail(event, err)
			return err
		}
		return nil
	})
	if errors.Is(err, errTickBudget) {
		h.health.Backlog = true
		return nil
	}
	if err == nil {
		h.recovered()
	}
	return err
}

// Retry ticks the host again at the latest time it was ticked with: the delivery of events that failed, without
// advancing the host's clock (a host fed by bars emits what its bars made due, nothing from the wall clock).
func (h *SettleHost) Retry() error {
	h.mu.Lock()
	at, due := h.lastMS, h.health.Degraded || h.health.Backlog
	h.mu.Unlock()
	if !due || at <= 0 {
		return nil
	}
	return h.Tick(at)
}

// RunRetry retries a degraded or backlogged host every period until ctx ends.
func (h *SettleHost) RunRetry(ctx context.Context, every time.Duration) {
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := h.Retry(); err != nil && ctx.Err() == nil {
				log.Warn("ledger settlement retry failed; it is retried", zap.Error(err))
			}
		}
	}
}

// Run ticks the host on the wall clock until ctx ends. A failed tick is logged and retried: a settlement that
// cannot be applied never stops the
func (h *SettleHost) Run(ctx context.Context, every time.Duration) {
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		if err := h.Tick(h.Clock.NowMS()); err != nil && ctx.Err() == nil {
			log.Warn("ledger settlement tick failed; it is retried", zap.Error(err))
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// venueFactKind lists the scheduled events a venue also reports as a fact (expiry, assignment, coupon,
// redemption): the ledger books whichever arrives first under the event's deterministic id, so the later one
// finds the identical or a differently priced record and is dropped.
func venueFactKind(k ledger.EventKind) bool {
	switch k {
	case ledger.EventCoupon, ledger.EventCouponPay, ledger.EventRedeem, ledger.EventExpiry, ledger.EventExpiryClose, ledger.EventExercise:
		return true
	}
	return false
}

// SettleWarnReceivableNoPayTime is the SettleWarning.Code of a receivable the host could not schedule.
const SettleWarnReceivableNoPayTime = "receivable_no_pay_time"

// resolvePayTime finds the pay time of a receivable that carries none: a dividend's from the corporate-action
// store (the row of its ex time), a coupon's from the bond's own schedule (the declaring event names the pay
// date; it counts only when the bond's terms list that date). 0 with a reason = unknown. A failing source is an
// error (the host holds its ticks, like every failing source read).
func (h *SettleHost) resolvePayTime(r ledger.Receivable) (int64, string, error) {
	kind, _, _ := strings.Cut(r.ID, ":")
	if i := strings.LastIndex(r.ID, ":"); i >= 0 {
		if at, err := strconv.ParseInt(r.ID[i+1:], 10, 64); err == nil && at > 0 {
			return h.resolveDeclared(r, kind, at)
		}
	}
	return 0, "the declaring event " + r.ID + " carries no time", nil
}

func (h *SettleHost) resolveDeclared(r ledger.Receivable, kind string, at int64) (int64, string, error) {
	switch kind {
	case "div":
		if h.corp == nil {
			return 0, "no corporate-action store is attached", nil
		}
		actions, err := h.corp.CorpActions(r.Instrument, at-1, at)
		if err != nil {
			return 0, "", err
		}
		for _, a := range actions {
			if a.Type == ledger.CorpDividend && a.ExMS == at {
				if a.PayMS > a.ExMS {
					return a.PayMS, "", nil
				}
				return 0, "the corporate-action store has no pay date after the ex date for this dividend", nil
			}
		}
		return 0, "the corporate-action store has no dividend with this ex date", nil
	case "coupon":
		si := h.emitter.Insts[r.Instrument]
		if si == nil || si.Bond == nil {
			return 0, "the instrument carries no bond terms", nil
		}
		coupons, err := si.Bond.Coupons(0, si.Bond.MaturityAtMS())
		if err != nil {
			return 0, "bond terms: " + err.Error(), nil
		}
		for _, c := range coupons {
			if c.AtMS == at {
				return at, "", nil
			}
		}
		return 0, "the bond's coupon schedule has no coupon on this pay date", nil
	}
	return 0, "the declaring event kind " + kind + " has no pay date source", nil
}
