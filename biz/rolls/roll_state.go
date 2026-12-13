package rolls

import (
	"sort"
	"sync"
	"time"

	"github.com/banbox/banbot/strat/engine"

	exacct "github.com/banbox/banbot/execution/account"

	"github.com/banbox/banbot/execution/ledger"

	"github.com/banbox/banbot/biz"
	accountpkg "github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/notify"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"go.uber.org/zap"
)

// States of a roll record.
const (
	RollStatePendingClose      = "pending_close"
	RollStateClosedPendingOpen = "closed_pending_open"
	RollStateDone              = "done"
	RollStateFailed            = "failed"
)

// Typed codes of the roll close events beyond the rule.Reason, Guard* and venue_* codes.
const (
	// RejectRollCloseFailed is the code of the EvtOrderRejected sent when the old leg of a live roll could not be
	// closed and the position stays on the old contract.
	RejectRollCloseFailed = "roll_close_failed"

	RollReasonUnfilled   = "unfilled"    // the close was sent (or matched) and did not fill
	rollReasonSendFailed = "send_failed" // the manager could not submit the close
	RollReasonNoMarket   = "no_market"   // the old contract has no bar and no market
	rollReasonHeld       = "held"        // retry_next_session: waiting for the next trading day
)

// rollConfirmWait is how long a live roll waits, inside the bar, for the venue to confirm the close before the
// entry leg is decided: long enough for a market order to come back filled, short enough not to stall the bar
// loop. A close not confirmed in time is settled by the next bar.
var rollConfirmWait = 3 * time.Second

const rollEps = 1e-9

// rollLeg is the record of one rolled order. The leading fields are the entry leg recorded at the roll decision
// (the Hub journal kept them under the name hubRollIntent); the rest is the state machine.
type RollLeg struct {
	Key        string // command identity of the entry (strat.RollEntryCommandID)
	Strategy   string
	TimeFrame  string
	SignalSid  int32
	From       int64  // order id of the old leg
	FromSymbol string // contract of the old leg
	Short      bool
	Qty        float64 // quantity held when the roll was decided
	Tag        string
	Leverage   float64
	StopLoss   float64 // price level of the old leg, in its contract's raw prices
	TakeProfit float64
	AtMS       int64
	Placed     bool // the entry has an outcome (kept for journals that predate State)

	ToSymbol  string  `json:",omitempty"` // contract in effect at the decision
	Ratio     float64 `json:",omitempty"` // new price / old price, converts the protective levels
	CloseOnly bool    `json:",omitempty"` // policy close_only: no entry leg
	State     string  `json:",omitempty"`
	Tries     int     `json:",omitempty"` // attempts that did not close the leg
	LastBarMS int64   `json:",omitempty"` // the last bar this leg was attempted on
	Sends     int     `json:",omitempty"` // close commands submitted (the attempt number of the next command id)
	Sent      bool    `json:",omitempty"` // the last submitted close may still be working
	Reason    string  `json:",omitempty"` // cause of the last deferral or of the failure
	ClosedQty float64 `json:",omitempty"` // quantity closed on the old contract
	HoldDay   int32   `json:",omitempty"` // retry_next_session: trading day to wait out
	OpenTries int     `json:",omitempty"` // bars the entry was deferred because the new contract was blocked
	Alerted   bool    `json:",omitempty"`
}

func (l RollLeg) Phase() string {
	switch {
	case l.State != "":
		return l.State
	case l.Placed:
		return RollStateDone
	}
	return RollStatePendingClose
}

// active reports whether the record still has something to do.
func (l RollLeg) active() bool {
	switch l.Phase() {
	case RollStatePendingClose, RollStateClosedPendingOpen:
		return true
	case RollStateFailed:
		return !l.Placed && !l.CloseOnly && l.ClosedQty > rollEps
	}
	return false
}

// rollStore is the durable home of the records. Every method is called with the lock held except lockRolls.
type rollStore interface {
	LockRolls() (unlock func())
	RollMap() map[string]*RollLeg
	SaveRolls() error
}

// memRollStore keeps the records in memory (back-test, shared account).
type MemRollStore struct {
	mu   sync.Mutex
	legs map[string]*RollLeg
}

func (s *MemRollStore) LockRolls() func() { s.mu.Lock(); return s.mu.Unlock }

func (s *MemRollStore) RollMap() map[string]*RollLeg {
	if s.legs == nil {
		s.legs = map[string]*RollLeg{}
	}
	return s.legs
}

func (s *MemRollStore) SaveRolls() error { return nil }

// rollTryKind is the outcome of one attempt to close an old leg.
type rollTryKind int

const (
	TryClosed   rollTryKind = iota // the leg is flat
	TryDeferred                    // not closed; the cause is Reason
	TrySkip                        // not a bar this leg is attempted on
	tryPending                     // the close was submitted, its outcome is not known yet
	TryFatal                       // the venue refused for a reason that never passes (Reason)
	TryForced                      // the leg was closed by the fallback at the last known price
)

type RollTry struct {
	Kind    rollTryKind
	Reason  string
	NoCount bool // a deferral that does not use up an attempt (the session is closed)
}

// rollExec is the manager-specific part of the state machine: how one attempt to close the old leg is made.
type RollExec interface {
	// begin runs once when the records of a roll were opened (the back-test places the pending exits).
	Begin(b *RollBook, job *strat.StratJob, ods []*ormo.InOutOrder, evt *orm.AdjEvent)
	// working reports that a close of od was submitted and is still on its way or resting at the market.
	Working(od *ormo.InOutOrder) bool
	// try makes one attempt to close the leg on bar.
	Try(b *RollBook, leg *RollLeg, od *ormo.InOutOrder, job *strat.StratJob, bar *orm.DataSeries) RollTry
	// canOpen is the pre-check of the entry leg on the new contract.
	CanOpen(b *RollBook, leg *RollLeg, job *strat.StratJob, bar *orm.DataSeries) (ok bool, reason string)
	// opened is told which orders the release of an entry produced.
	Opened(b *RollBook, ents []*ormo.InOutOrder, bar *orm.DataSeries)
}

// rollForcer is implemented by an executor that closes an exhausted leg at the last known price (the back-test).
type rollForcer interface {
	ForceClose(b *RollBook, leg *RollLeg, od *ormo.InOutOrder, atMS int64) bool
}

// rollEnv is what a manager lends the book.
type RollEnv struct {
	Deps       *biz.RuntimeDeps
	Account    string // account of the manager, as jobs and events name it
	Mgr        func() accountpkg.IOrderMgr
	Owns       func(*strat.StratJob) bool
	Clock      func() int64
	KeepOnFail bool // the entry stays pending when ProcessOrders failed without an outcome (Hub: transient error)
}

// rollBook is the state machine of one manager.
type RollBook struct {
	env   RollEnv
	store rollStore
	Exec  RollExec

	rmu      sync.Mutex
	refusals map[int64]string                // old-leg order id -> last venue refusal code
	ods      map[string]*ormo.InOutOrder     // transient: the old leg object (back-test)
	inss     map[string]*orm.Instrument      // transient: the old contract
	limits   map[string]rollLimitCacheRecord // price band snapshots by symbol and trading day
}

func NewRollBook(env RollEnv, store rollStore, exec RollExec) *RollBook {
	b := &RollBook{env: env, store: store, Exec: exec, refusals: map[int64]string{}, ods: map[string]*ormo.InOutOrder{},
		inss: map[string]*orm.Instrument{}, limits: map[string]rollLimitCacheRecord{}}
	if st := env.Deps.Strategies; st != nil && env.Account != "" {
		st.AddRejectObserver(b.observeReject)
	}
	return b
}

func (b *RollBook) logger() *zap.Logger { return b.env.Deps.Logger() }

func (b *RollBook) strategies() *engine.State {
	if b.env.Deps == nil {
		return nil
	}
	return b.env.Deps.Strategies
}

// observeReject remembers why the venue refused the close of an old leg (the strategy hears of it too). It runs
// inside the manager's projection, so it takes no store lock.
func (b *RollBook) observeReject(account string, od *ormo.InOutOrder, code string, enter bool) {
	if enter || od == nil || od.IOrder == nil || account != b.env.Account || (od.ExitTag != "" && od.ExitTag != core.ExitTagRoll) {
		return
	}
	b.rmu.Lock()
	if len(b.refusals) > 256 {
		b.refusals = map[int64]string{}
	}
	b.refusals[od.ID] = code
	b.rmu.Unlock()
}

func (b *RollBook) takeRefusal(orderID int64) string {
	b.rmu.Lock()
	defer b.rmu.Unlock()
	code := b.refusals[orderID]
	delete(b.refusals, orderID)
	return code
}

// Legs returns copies of the records, by order id.
func (b *RollBook) Legs() []RollLeg {
	unlock := b.store.LockRolls()
	defer unlock()
	var out []RollLeg
	for _, l := range b.store.RollMap() {
		out = append(out, *l)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].From < out[j].From })
	return out
}

func (b *RollBook) snapshot(key string) (RollLeg, bool) {
	unlock := b.store.LockRolls()
	defer unlock()
	if l := b.store.RollMap()[key]; l != nil {
		return *l, true
	}
	return RollLeg{}, false
}

// mutate changes a record and saves it before the caller acts on the change; it returns the new copy.
func (b *RollBook) mutate(key string, fn func(*RollLeg)) RollLeg {
	unlock := b.store.LockRolls()
	defer unlock()
	l := b.store.RollMap()[key]
	if l == nil {
		return RollLeg{}
	}
	fn(l)
	if err := b.store.SaveRolls(); err != nil {
		b.logger().Error("saving the roll state failed", zap.String("key", key), zap.Error(err))
	}
	return *l
}

// open records the legs of a roll decided for job: one record per old order still holding a quantity. A record
// that exists (the roll is replayed after a restart) is left as it is. It reports the orders that are new.
func (b *RollBook) Open(job *strat.StratJob, ods []*ormo.InOutOrder, evt *orm.AdjEvent, closeOnly bool) []*ormo.InOutOrder {
	var fresh []*ormo.InOutOrder
	unlock := b.store.LockRolls()
	legs := b.store.RollMap()
	for _, od := range ods {
		qty := od.HoldAmount()
		if od == nil || od.IOrder == nil || !(qty > 0) {
			continue
		}
		key := strat.RollEntryCommandID(od.ID)
		if legs[key] != nil {
			b.noteTransient(key, od, evt)
			continue
		}
		leg := &RollLeg{Key: key, Strategy: od.Strategy, TimeFrame: od.Timeframe, SignalSid: job.Ins.ID, From: od.ID, FromSymbol: od.Symbol,
			Short: od.Short, Qty: qty, Tag: od.EnterTag, Leverage: od.Leverage, AtMS: b.now(), State: RollStatePendingClose,
			CloseOnly: closeOnly}
		if evt != nil {
			leg.Ratio = evt.PriceRatio
			if evt.SubIns != nil {
				leg.ToSymbol = evt.SubIns.Symbol
			}
		}
		if sl := od.GetStopLoss(); sl != nil {
			leg.StopLoss = sl.Price
		}
		if tp := od.GetTakeProfit(); tp != nil {
			leg.TakeProfit = tp.Price
		}
		legs[key] = leg
		b.noteTransient(key, od, evt)
		fresh = append(fresh, od)
	}
	if len(fresh) > 0 {
		if err := b.store.SaveRolls(); err != nil {
			b.logger().Error("saving the roll state failed", zap.Error(err))
		}
	}
	unlock()
	return fresh
}

func (b *RollBook) noteTransient(key string, od *ormo.InOutOrder, evt *orm.AdjEvent) {
	b.rmu.Lock()
	b.ods[key] = od
	if evt != nil && evt.PrevSubIns != nil {
		b.inss[key] = evt.PrevSubIns
	}
	b.rmu.Unlock()
}

func (b *RollBook) now() int64 {
	if b.env.Clock != nil {
		return b.env.Clock()
	}
	return 0
}

// pending reports whether a record of the continuous instrument sid still waits for its old leg to close.
func (b *RollBook) pending(sid int32) bool {
	unlock := b.store.LockRolls()
	defer unlock()
	for _, l := range b.store.RollMap() {
		if l.SignalSid == sid && l.Phase() == RollStatePendingClose {
			return true
		}
	}
	return false
}

// step advances the records of the continuous series of bar by one bar. Warm-up bars change nothing.
func (b *RollBook) Step(bar *orm.DataSeries) {
	if b == nil || bar == nil || bar.IsWarmUp {
		return
	}
	unlock := b.store.LockRolls()
	var keys []string
	for key, l := range b.store.RollMap() {
		if l.SignalSid == bar.Sid && l.active() {
			keys = append(keys, key)
		}
	}
	unlock()
	if len(keys) == 0 {
		return
	}
	sort.Slice(keys, func(i, j int) bool {
		li, _ := b.snapshot(keys[i])
		lj, _ := b.snapshot(keys[j])
		return li.From < lj.From
	})
	for _, key := range keys {
		leg, ok := b.snapshot(key)
		if !ok || !leg.active() {
			continue
		}
		job := b.jobOf(&leg)
		if job == nil {
			continue
		}
		switch leg.Phase() {
		case RollStatePendingClose:
			b.advanceClose(leg, job, bar)
		default:
			b.release(leg, job, bar)
		}
	}
}

func (b *RollBook) jobOf(leg *RollLeg) *strat.StratJob {
	st := b.strategies()
	if st == nil {
		return nil
	}
	for _, job := range st.CollectJobs() {
		if job != nil && job.Ins != nil && job.Strat != nil && job.Ins.ID == leg.SignalSid && job.Strat.Name == leg.Strategy &&
			job.TimeFrame == leg.TimeFrame && b.env.Owns(job) {
			return job
		}
	}
	return nil
}

// lookup finds the old leg's order object.
func (b *RollBook) lookup(leg *RollLeg) *ormo.InOutOrder {
	if orders := b.env.Deps.Orders; orders != nil {
		ods, lock := orders.GetOpenODs(b.env.Account)
		lock.Lock()
		od := ods[leg.From]
		lock.Unlock()
		if od != nil {
			return od
		}
	}
	b.rmu.Lock()
	defer b.rmu.Unlock()
	return b.ods[leg.Key]
}

// rollHold is the quantity of the old leg still open and the quantity closed so far. An order that cannot be found
// is flat once a close was submitted for it (it was archived), and unknown before: the roll never opens the new
// leg on the strength of an order it has not seen.
func rollHold(leg *RollLeg, od *ormo.InOutOrder) (hold, closed float64) {
	if od == nil || od.IOrder == nil || od.Enter == nil {
		if leg.Sends == 0 && !leg.Sent && leg.ClosedQty <= rollEps {
			return leg.Qty, 0
		}
		return 0, leg.Qty
	}
	if od.Status >= ormo.InOutStatusFullExit {
		return 0, leg.Qty
	}
	hold = min(max(od.HoldAmount(), 0), leg.Qty)
	return hold, leg.Qty - hold
}

func (b *RollBook) OldInstrument(leg *RollLeg) *orm.Instrument {
	b.rmu.Lock()
	ins := b.inss[leg.Key]
	b.rmu.Unlock()
	if ins != nil {
		return ins
	}
	if syms := b.env.Deps.Symbols; syms != nil {
		if got, err := syms.Resolve(leg.FromSymbol); err == nil {
			return got
		}
	}
	return nil
}

// closeBounds returns the retry bound and the terminal behaviour configured for the old contract's market.
func (b *RollBook) closeBounds(old *orm.Instrument) (retries int, onFail string) {
	var rc *config.RollConfig
	if st := b.strategies(); st != nil && old != nil {
		rc = st.RollConfigOf(old)
	}
	return rc.CloseRetries(), rc.CloseFail()
}

// dayOf is the trading day (YYYYMMDD of the instrument's calendar) the time ms belongs to.
func (b *RollBook) dayOf(old *orm.Instrument, ms int64) int32 {
	var cal *calendar.Calendar
	if syms := b.env.Deps.Symbols; syms != nil && old != nil {
		cal = syms.Calendar(old)
	}
	if cal != nil {
		if day, ok := cal.TradingDay(ms); ok {
			return day
		}
	}
	t := time.UnixMilli(ms).UTC()
	return int32(t.Year()*10000 + int(t.Month())*100 + t.Day())
}

func (b *RollBook) advanceClose(leg RollLeg, job *strat.StratJob, bar *orm.DataSeries) {
	od := b.lookup(&leg)
	hold, closed := rollHold(&leg, od)
	if hold <= rollEps {
		leg = b.markClosed(leg, closed)
		b.release(leg, job, bar)
		return
	}
	if leg.TimeFrame != "" && bar.TimeFrame != leg.TimeFrame || leg.LastBarMS == bar.TimeMS {
		return
	}
	old := b.OldInstrument(&leg)
	retries, onFail := b.closeBounds(old)
	if leg.HoldDay > 0 && b.dayOf(old, bar.TimeMS) <= leg.HoldDay {
		b.mutate(leg.Key, func(l *RollLeg) { l.LastBarMS = bar.TimeMS })
		return
	}
	if leg.Sent {
		// the close submitted on an earlier bar: still on its way, or it ended without closing the leg
		if b.Exec.Working(od) {
			return
		}
		code := b.takeRefusal(leg.From)
		leg = b.mutate(leg.Key, func(l *RollLeg) { l.Sent = false })
		if code != "" && !exacct.RollCloseRetryable(code) {
			b.fail(leg, job, od, code)
			return
		}
		if code == "" {
			code = RollReasonUnfilled
		}
		if b.countAttempt(leg, job, od, bar, code, retries, onFail) {
			return
		}
		leg, _ = b.snapshot(leg.Key)
	}
	res := b.Exec.Try(b, &leg, od, job, bar)
	switch res.Kind {
	case TrySkip:
	case TryClosed, TryForced:
		od = b.lookup(&leg)
		_, closed = rollHold(&leg, od)
		if res.Kind == TryForced {
			b.emitClose(job, od, leg, strat.RollStageForced, res.Reason, retries)
		}
		leg = b.mutate(leg.Key, func(l *RollLeg) { l.LastBarMS = bar.TimeMS })
		leg = b.markClosed(leg, closed)
		b.release(leg, job, bar)
	case tryPending:
		b.mutate(leg.Key, func(l *RollLeg) { l.LastBarMS = bar.TimeMS })
	case TryFatal:
		leg = b.mutate(leg.Key, func(l *RollLeg) { l.Sent = false })
		b.fail(leg, job, od, res.Reason)
	default:
		leg = b.mutate(leg.Key, func(l *RollLeg) { l.Sent = false })
		if res.NoCount {
			b.mutate(leg.Key, func(l *RollLeg) { l.LastBarMS, l.Reason = bar.TimeMS, res.Reason })
			b.emitClose(job, od, leg, strat.RollStageDeferred, res.Reason, retries)
			return
		}
		b.countAttempt(leg, job, od, bar, res.Reason, retries, onFail)
	}
}

// markClosed records that the old leg is flat (closed is the quantity closed).
func (b *RollBook) markClosed(leg RollLeg, closed float64) RollLeg {
	return b.mutate(leg.Key, func(l *RollLeg) {
		l.State, l.ClosedQty, l.Sent = RollStateClosedPendingOpen, closed, false
	})
}

// countAttempt books an attempt that did not close the leg. It reports true when the leg ended (retries used up).
func (b *RollBook) countAttempt(leg RollLeg, job *strat.StratJob, od *ormo.InOutOrder, bar *orm.DataSeries, reason string, retries int, onFail string) bool {
	l := b.mutate(leg.Key, func(l *RollLeg) { l.Tries++; l.Reason, l.LastBarMS = reason, bar.TimeMS })
	b.emitClose(job, od, l, strat.RollStageDeferred, reason, retries)
	if l.Tries <= retries {
		return false
	}
	b.exhaust(l, job, od, bar, reason, onFail)
	return true
}

// exhaust ends a leg whose retry bound ran out: the back-test closes it at the old contract's last known price,
// live and dry-run hold the position (or wait for the next trading day, by configuration).
func (b *RollBook) exhaust(leg RollLeg, job *strat.StratJob, od *ormo.InOutOrder, bar *orm.DataSeries, cause, onFail string) {
	retries, _ := b.closeBounds(b.OldInstrument(&leg))
	if f, ok := b.Exec.(rollForcer); ok && f.ForceClose(b, &leg, od, bar.TimeMS) {
		_, closed := rollHold(&leg, b.lookup(&leg))
		b.emitClose(job, od, leg, strat.RollStageForced, cause, retries)
		leg = b.markClosed(leg, closed)
		b.release(leg, job, bar)
		return
	}
	if onFail == config.OnCloseFailRetryNextSession {
		day := b.dayOf(b.OldInstrument(&leg), bar.TimeMS)
		l := b.mutate(leg.Key, func(l *RollLeg) { l.Tries, l.HoldDay, l.Reason = 0, day, rollReasonHeld })
		b.alert(&l, "the close of the old contract is not done after the retry bound; it is tried again from the next trading day", cause)
		return
	}
	b.fail(leg, job, od, cause)
}

// fail ends a leg the old contract could not close: the position stays, the strategy and the operator are told.
func (b *RollBook) fail(leg RollLeg, job *strat.StratJob, od *ormo.InOutOrder, cause string) {
	retries, _ := b.closeBounds(b.OldInstrument(&leg))
	_, closed := rollHold(&leg, od)
	l := b.mutate(leg.Key, func(l *RollLeg) {
		l.State, l.Reason, l.Sent = RollStateFailed, cause, false
		l.ClosedQty = max(l.ClosedQty, closed)
	})
	b.emitClose(job, od, l, strat.RollStageFailed, cause, retries)
	if st := b.strategies(); st != nil && od != nil && od.IOrder != nil {
		st.NotifyOrderRejected(job.Account, od, RejectRollCloseFailed, false)
	}
	b.alert(&l, "the close of the old contract failed; the position stays on it and is not rolled automatically (the expiry guard remains)", cause)
	if l.ClosedQty > rollEps && !l.CloseOnly {
		b.release(l, job, nil)
	}
}

func (b *RollBook) alert(leg *RollLeg, msg, cause string) {
	b.logger().Error("roll close: "+msg, zap.String("from", leg.FromSymbol), zap.String("to", leg.ToSymbol), zap.Int64("order", leg.From),
		zap.String("strategy", leg.Strategy), zap.String("cause", cause), zap.Int("tries", leg.Tries), zap.Float64("qty", leg.Qty-leg.ClosedQty))
	notify.SendMap(b.env.Deps.Context(), b.env.Deps.Notifications, map[string]interface{}{"type": notify.MsgTypeException, "status": "roll_close_failed",
		"text": "roll " + leg.FromSymbol + " -> " + leg.ToSymbol + " (" + leg.Strategy + "): " + msg + " [" + cause + "]"})
}

func (b *RollBook) emitClose(job *strat.StratJob, od *ormo.InOutOrder, leg RollLeg, stage, reason string, retries int) {
	if job == nil {
		return
	}
	engine.Of(job).Eng().NotifyRollClose(&strat.RollClose{Stage: stage, Reason: reason, Try: leg.Tries, Bars: retries, OrderID: leg.From,
		From: leg.FromSymbol, To: leg.ToSymbol, Tag: leg.Tag, Short: leg.Short, Qty: max(leg.Qty-leg.ClosedQty, 0)})
}

// release places the entry leg of a roll once the old leg is flat (or ended in part): the quantity actually
// closed, on the contract in effect. bar is nil when the call comes from a failure inside a bar step.
func (b *RollBook) release(leg RollLeg, job *strat.StratJob, bar *orm.DataSeries) {
	if leg.Placed {
		return
	}
	if leg.CloseOnly || leg.ClosedQty <= rollEps {
		b.mutate(leg.Key, func(l *RollLeg) { l.Placed = true; l.State = DoneOrFailed(l) })
		return
	}
	mgr := b.env.Mgr()
	if mgr == nil || job.Facts().Mapped() == nil {
		return
	}
	if bar != nil {
		if ok, why := b.Exec.CanOpen(b, &leg, job, bar); !ok {
			if why != ledger.GuardOutOfSession {
				retries, _ := b.closeBounds(b.OldInstrument(&leg))
				l := b.mutate(leg.Key, func(l *RollLeg) { l.OpenTries++ })
				b.logger().Warn("roll: the new contract cannot take the entry now, deferred", zap.String("to", job.Facts().Mapped().Symbol), zap.String("why", why), zap.Int("tries", l.OpenTries))
				if l.OpenTries <= retries {
					return
				}
			} else {
				return
			}
		}
	}
	ratio := leg.Ratio
	if ratio <= 0 {
		ratio = 1
	}
	req := strat.RollEntryRequest(leg.Strategy, leg.From, leg.Tag, leg.Short, leg.ClosedQty, leg.Leverage, leg.StopLoss, leg.TakeProfit, ratio)
	engine.Of(job).HoldRollEntry(req)
	if !engine.Of(job).TakeRollEntries() {
		return
	}
	ents, _, err := mgr.ProcessOrders(job)
	if bar != nil {
		b.Exec.Opened(b, ents, bar)
	}
	if err != nil {
		rejectRoll(b.logger(), job, err)
	}
	if now, ok := b.snapshot(leg.Key); err != nil && b.env.KeepOnFail && ok && !now.Placed {
		return // the manager has no outcome for the entry yet: it is offered again with the same identity
	}
	b.mutate(leg.Key, func(l *RollLeg) { l.Placed = true; l.State = DoneOrFailed(l) })
}

func DoneOrFailed(l *RollLeg) string {
	if l.Phase() == RollStateFailed {
		return RollStateFailed
	}
	return RollStateDone
}
