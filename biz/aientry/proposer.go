package aientry

import (
	"context"
	"fmt"
	"maps"
	"strconv"
	"sync"
	"time"

	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/llm/advice"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
	"github.com/banbox/banexg/log"
	utils2 "github.com/banbox/banexg/utils"
	"go.uber.org/zap"
)

// The proposer asks a model for the entries of a paper run. The trading goroutine only builds the question and
// queues it; the model is called, and everything is written, on goroutines of the proposer. An answer that has not
// arrived when the next bar of its job does is no answer.

const (
	proposeWorkers  = 4
	proposeQueue    = 16   // questions waiting for a worker; more are declined
	proposeWrites   = 1024 // records and outcomes waiting to be written
	proposeFailures = 5    // failed questions in a row that open the breaker
	proposeRestMin  = 10 * time.Minute
	proposeRestMax  = 2 * time.Hour
	storeWait       = 2 * time.Second
	// minCallTime is the least time a call is started with, at most a quarter of Deadline.
	minCallTime = time.Second
)

// Codes of a question that was recorded without asking, besides those of strat.
const (
	CodeQueueFull       = "queue_full"
	CodeBreaker         = "breaker"
	CodeRunBudget       = "over_budget"
	CodePosturePriority = "posture_priority"
	CodeNoTime          = "no_time" // too little of the deadline was left when a worker was free
	BreakerFailing      = "questions_failing"
	codeShutdown        = "shutdown"
	codeUndelivered     = "undelivered"
)

// Options of a Proposer. Engine, Store, Prompt, Account, Deadline, Clock and Spawn are required.
type Options struct {
	Engine       *advice.Engine
	Store        advice.Store
	Prompt       advice.Prompt
	Account      string // the only account asked for, jobs of others are not covered
	ShareAmounts bool   // ai_advice.share_account_data
	Shadow       bool   // answers are recorded and never acted on
	Deadline     time.Duration
	Clock        func() int64
	CallsPerRun  int     // 0 = no limit besides the daily budget of the engine
	USDPerRun    float64 // 0 = no limit
	// Spawn runs fn on a goroutine its owner waits for, false when the owner is closed.
	Spawn func(name string, fn func()) bool
	// Ready waits for the provider to be free, and returns why it must not be asked, "" to ask. May be nil.
	Ready func(ctx context.Context, deadlineMS int64) string
	// Guard runs call under a context its owner may cancel. May be nil.
	Guard func(ctx context.Context, call func(context.Context))
	// Answered sees every record of a question that was asked. May be nil.
	Answered func(advice.Record)
}

// Status counts what a Proposer did since the start of the run.
type Status struct {
	Shadow         bool             `json:"shadow"` // nothing is entered
	Asked          int64            `json:"asked"`  // model calls sent
	Answered       int64            `json:"answered"`
	None           int64            `json:"none"` // answers that allow no entry
	Failed         int64            `json:"failed"`
	Entered        int64            `json:"entered"` // entry orders placed
	Refused        map[string]int64 `json:"refused"` // questions and answers without an entry, by reason code
	LastRefusal    string           `json:"last_refusal"`
	LastRefusalMS  int64            `json:"last_refusal_ms"`
	LastError      string           `json:"last_error"` // of the last failed question, untrusted
	Breaker        string           `json:"breaker"`    // reason code, "" when closed
	BreakerUntilMS int64            `json:"breaker_until_ms"`
	CallsPerRun    int              `json:"calls_per_run"`
	USDPerRun      float64          `json:"usd_per_run"`
	RunCalls       int              `json:"run_calls"`
	RunUSD         float64          `json:"run_usd"`
	// StoreFailed counts the decisions that could not be stored; none of their verdicts was used.
	StoreFailed int64 `json:"store_failed,omitempty"`
}

type proposal struct {
	ticket   string
	pt       advice.Point
	snap     advice.Snapshot
	bounds   advice.Bounds
	deadline int64
	usd      float64 // held against USDPerRun until the question is settled
	ctx      context.Context
	cancel   context.CancelFunc

	// the fields below are guarded by Proposer.mu
	done, late, delivered, ordered bool
	refused                        string // the last reason an answer with a side was not entered
	record                         advice.Record
	answer                         strat.ProposalAnswer
}

type write func(ctx context.Context) error

// Proposer is the engine.ProposalPort of a paper run. It is safe for concurrent use.
type Proposer struct {
	o       Options
	ctx     context.Context
	work    chan *proposal
	writes  chan write
	workers sync.WaitGroup
	done    chan struct{} // closed once everything is written

	mu      sync.Mutex // map and counter access only, never held across input or output
	items   map[string]*proposal
	entries map[string]string // entry ID to ticket
	window  Window
	seq     int
	status  Status
	fails   int
	rest    time.Duration
	heldUSD float64       // of the questions queued or being answered
	fastest time.Duration // shortest answer of the run, 0 before the first
	okBar   int64         // last bar with an answer, its failures do not count
	failBar int64         // last bar whose failure was counted
}

var _ engine.ProposalPort = (*Proposer)(nil)

// NewProposer starts the goroutines of a proposer. They end with ctx; Wait returns once they have written what they
// hold.
func NewProposer(ctx context.Context, o Options) (*Proposer, error) {
	if o.Engine == nil || o.Store == nil || o.Prompt.System == "" || o.Account == "" || o.Deadline <= 0 || o.Clock == nil || o.Spawn == nil {
		return nil, fmt.Errorf("ai_advice.propose: incomplete options")
	}
	p := &Proposer{o: o, ctx: ctx, work: make(chan *proposal, proposeQueue), writes: make(chan write, proposeWrites), done: make(chan struct{}),
		items: map[string]*proposal{}, entries: map[string]string{},
		status: Status{Shadow: o.Shadow, Refused: map[string]int64{}, CallsPerRun: o.CallsPerRun, USDPerRun: o.USDPerRun}}
	for range proposeWorkers {
		p.workers.Add(1)
		if !o.Spawn("runtime.advice propose", func() { defer p.workers.Done(); p.serve() }) {
			p.workers.Done()
		}
	}
	if !o.Spawn("runtime.advice propose records", p.record) {
		close(p.done)
	}
	return p, nil
}

// Wait returns when the context has ended and everything is written.
func (p *Proposer) Wait() { <-p.done }

// Status returns the counts.
func (p *Proposer) Status() Status {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.status
	s.StoreFailed = p.o.Engine.StoreFailures()
	if p.o.Clock() >= s.BreakerUntilMS {
		s.Breaker, s.BreakerUntilMS = "", 0
	}
	s.Refused = maps.Clone(s.Refused)
	return s
}

// refuse counts a question or answer without an entry. p.mu is held.
func (p *Proposer) refuse(code string) {
	p.status.Refused[code]++
	p.status.LastRefusal, p.status.LastRefusalMS = code, p.o.Clock()
}

// AskProposal implements engine.ProposalPort. It never blocks: a question that cannot be asked is recorded as such.
func (p *Proposer) AskProposal(q engine.ProposalQuestion) (string, string) {
	if q.Account != p.o.Account {
		p.mu.Lock()
		p.refuse(strat.ProposalNotCovered)
		p.mu.Unlock()
		return "", strat.ProposalNotCovered
	}
	pt, snap, bounds := Request(q, p.o.ShareAmounts)
	frozen, err := snap.Freeze()
	if err != nil {
		return "", strat.ProposalError
	}
	if len(frozen.JSON) > advice.MaxProposalInput {
		return "", strat.ProposalTooLarge
	}
	now := p.o.Clock()
	deadline := now + p.o.Deadline.Milliseconds()
	if tfMS := int64(utils2.TFToSecs(q.TimeFrame)) * 1000; tfMS > 1000 {
		deadline = min(deadline, q.BarMS+tfMS-1000) // never past the next close
	}
	item := &proposal{pt: pt, snap: snap, bounds: bounds, deadline: deadline}
	if p.o.USDPerRun > 0 {
		est, err := p.o.Engine.Estimate(pt, p.o.Prompt, snap, bounds)
		if err != nil {
			return "", strat.ProposalError
		}
		item.usd = est.USD
	}
	item.ctx, item.cancel = context.WithCancel(p.ctx)

	p.mu.Lock()
	defer p.mu.Unlock()
	p.seq++
	item.ticket = "p" + strconv.Itoa(p.seq)
	code, status := "", advice.StatusAbandoned
	switch {
	case now < p.status.BreakerUntilMS && p.status.BreakerUntilMS-now <= proposeRestMax.Milliseconds():
		code = CodeBreaker
	case p.o.CallsPerRun > 0 && p.status.RunCalls >= p.o.CallsPerRun || p.o.USDPerRun > 0 && p.status.RunUSD+p.heldUSD+item.usd > p.o.USDPerRun:
		code, status = CodeRunBudget, advice.StatusOverBudget
	default:
		select {
		case p.work <- item:
			p.status.RunCalls++
			p.heldUSD += item.usd
		default:
			code = CodeQueueFull
		}
	}
	if code != "" {
		item.done, item.answer = true, strat.ProposalAnswer{Reason: code}
		p.refuse(code)
		p.put(func(ctx context.Context) error { p.decline(ctx, item, status, code); return nil })
	}
	p.items[item.ticket] = item
	if old := p.window.Add(pt, item.ticket); old != "" {
		p.retire(old)
	}
	return item.ticket, ""
}

func (p *Proposer) decline(ctx context.Context, item *proposal, status advice.Status, code string) {
	p.o.Engine.Decline(ctx, item.pt, p.o.Prompt, item.snap, item.bounds, time.UnixMilli(item.deadline), status, code)
}

// put queues a write without waiting.
func (p *Proposer) put(w write) {
	select {
	case p.writes <- w:
	default:
		log.Warn("ai_advice.propose: the records fall behind, one is lost")
	}
}

// TakeProposal implements engine.ProposalPort. A question without an answer by now gets none: its call runs on until
// its own deadline and an answer it still brings is stored as expired, so that a replay opens nothing either.
func (p *Proposer) TakeProposal(ticket string) (strat.ProposalAnswer, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	item := p.items[ticket]
	if item == nil {
		return strat.ProposalAnswer{}, false
	}
	item.delivered = true
	if !item.done {
		item.late = true
		p.refuse(strat.ProposalTimeout)
		return strat.ProposalAnswer{}, false
	}
	return item.answer, true
}

// ResolveProposal implements engine.ProposalPort.
func (p *Proposer) ResolveProposal(ticket string, refPrice float64) strat.ProposalAnswer {
	p.mu.Lock()
	defer p.mu.Unlock()
	item := p.items[ticket]
	if item == nil || item.late || !item.done {
		return strat.ProposalAnswer{Reason: strat.ProposalStalePrice}
	}
	return Resolve(item.record, item.bounds, item.answer, refPrice)
}

// side of the answer of a question that is still of use, "" when there is none. p.mu is held.
func (item *proposal) side() string {
	if !item.done || item.late {
		return ""
	}
	return item.answer.Side
}

func (p *Proposer) outcome(item *proposal, id string, act advice.Effect, ratio float64, reason string) write {
	row := advice.Outcome{ID: id, RecordID: item.record.ID, AtMS: p.o.Clock(), Instrument: item.pt.Instrument, Side: item.answer.Side,
		Act: act, Ratio: ratio, Reason: reason, Hypothetical: p.o.Shadow}
	return func(ctx context.Context) error { return p.o.Store.AddOutcomes(ctx, []advice.Outcome{row}, nil) }
}

// DropProposal implements engine.ProposalDropObserver: an answer was not entered. An answer the paper run got too
// late for reasons of its own is stored as expired, so that a replay does not enter on it.
func (p *Proposer) DropProposal(ticket, reason string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	item := p.items[ticket]
	if item == nil || item.side() == "" {
		return // the record says why already
	}
	if reason == strat.ProposalShadow {
		p.put(p.outcome(item, "shadow-"+item.record.ID, advice.EffectPassed, item.answer.Ratio, ""))
		return
	}
	p.refuse(reason)
	item.refused = reason
	p.put(p.outcome(item, item.record.ID+"-"+reason, advice.EffectBlocked, 0, reason))
	switch reason {
	case strat.ProposalBarExpired, strat.ProposalStaleBar:
		item.late = true
		p.put(p.expire(item.record.ID, reason, "the bar could not be traded on it"))
	}
}

func (p *Proposer) expire(id, code, cause string) write {
	return func(ctx context.Context) error { return p.o.Store.Expire(ctx, id, code+": "+cause) }
}

// EntryGated records what the entry gate did with the entry of a proposal; entryID is the one the order will have.
func (p *Proposer) EntryGated(ticket, entryID string, gate strat.AdviceGate) {
	p.mu.Lock()
	defer p.mu.Unlock()
	item := p.items[ticket]
	if item == nil || item.side() == "" {
		return
	}
	switch {
	case gate.Act == strat.AdviceBlock:
		p.refuse(gate.Reason)
		item.refused = gate.Reason
		p.put(p.outcome(item, entryID+"p", advice.EffectBlocked, 0, gate.Reason))
	case gate.Act == strat.AdviceScale && gate.Ratio < 1:
		p.entries[entryID] = ticket
		p.put(p.outcome(item, entryID+"p", advice.EffectReduced, item.answer.Ratio*gate.Ratio, ""))
	default:
		p.entries[entryID] = ticket
		p.put(p.outcome(item, entryID+"p", advice.EffectPassed, item.answer.Ratio, ""))
	}
}

// Ordered links the order an entry of a proposal became.
func (p *Proposer) Ordered(entryID string, order advice.OrderRef) {
	p.mu.Lock()
	defer p.mu.Unlock()
	ticket, ok := p.entries[entryID]
	if !ok {
		return
	}
	delete(p.entries, entryID)
	item := p.items[ticket]
	if item == nil {
		return
	}
	item.ordered = true
	p.status.Entered++
	id := item.record.ID
	p.put(func(ctx context.Context) error {
		if err := p.o.Store.AddOutcomes(ctx, nil, map[string]advice.OrderRef{entryID + "p": order}); err != nil {
			return err
		}
		return p.o.Store.Mark(ctx, id, advice.EffectPassed, order.ID)
	})
}

// retire forgets a question no entry can name any longer and writes what became of its answer. p.mu is held.
func (p *Proposer) retire(ticket string) {
	item := p.items[ticket]
	if item == nil {
		return
	}
	delete(p.items, ticket)
	maps.DeleteFunc(p.entries, func(_, t string) bool { return t == ticket })
	item.cancel()
	if item.side() == "" || item.ordered || p.o.Shadow || !item.delivered {
		return
	}
	effect, id := advice.EffectDropped, item.record.ID
	if item.refused != "" {
		effect = advice.EffectBlocked
	}
	p.put(func(ctx context.Context) error { return p.o.Store.Mark(ctx, id, effect, "") })
}

func (p *Proposer) serve() {
	for {
		select {
		case <-p.ctx.Done():
			return
		case item := <-p.work:
			p.ask(item)
		}
	}
}

// ask answers one queued question.
func (p *Proposer) ask(item *proposal) {
	defer item.cancel()
	var rec advice.Record
	defer func() {
		if cause := recover(); cause != nil {
			_ = goroutine.Panicked("runtime.advice propose", cause)
			p.settle(item, rec, strat.ProposalAnswer{Reason: strat.ProposalError})
		}
	}()
	wait, cancel := context.WithTimeout(item.ctx, time.Duration(max(item.deadline-p.o.Clock(), 0))*time.Millisecond)
	defer cancel()
	code, status := p.unaskable(item)
	if code == "" && p.o.Ready != nil {
		if code = p.o.Ready(wait, item.deadline); code == "" {
			code, status = p.unaskable(item) // the wait may have used the time up
		}
	}
	if code != "" {
		rec = p.o.Engine.Decline(p.ctx, item.pt, p.o.Prompt, item.snap, item.bounds, time.UnixMilli(item.deadline), status, code)
		p.settle(item, rec, strat.ProposalAnswer{Reason: code, RecordID: rec.ID})
		return
	}
	call := func(ctx context.Context) {
		rec, _ = p.o.Engine.Ask(ctx, item.pt, p.o.Prompt, item.snap, item.bounds, time.UnixMilli(item.deadline))
	}
	if p.o.Guard != nil {
		p.o.Guard(item.ctx, call)
	} else {
		call(item.ctx)
	}
	p.settle(item, rec, Answer(rec, item.bounds))
	if p.o.Answered != nil {
		p.o.Answered(rec)
	}
}

// unaskable tells why a queued question must not be sent any more, "" when it may.
func (p *Proposer) unaskable(item *proposal) (string, advice.Status) {
	p.mu.Lock()
	defer p.mu.Unlock()
	need := max(min(minCallTime, p.o.Deadline/4), p.fastest)
	switch {
	case item.late || time.Duration(item.deadline-p.o.Clock())*time.Millisecond < need:
		return CodeNoTime, advice.StatusAbandoned
	case p.o.USDPerRun > 0 && p.status.RunUSD+item.usd > p.o.USDPerRun:
		return CodeRunBudget, advice.StatusOverBudget
	}
	return "", advice.StatusAbandoned
}

// settle hands the answer of a question to its ticket and counts it. Only a call that was sent counts as asked.
func (p *Proposer) settle(item *proposal, rec advice.Record, answer strat.ProposalAnswer) {
	p.mu.Lock()
	defer p.mu.Unlock()
	item.done, item.record, item.answer = true, rec, answer
	p.heldUSD = max(p.heldUSD-item.usd, 0)
	if rec.Sent {
		p.status.Asked++
		p.status.RunUSD += rec.Charge.USD
	} else {
		p.status.RunCalls--
	}
	if rec.Status == advice.StatusOK {
		if took := time.Duration(rec.LatencyMS) * time.Millisecond; p.fastest == 0 || took < p.fastest {
			p.fastest = took
		}
		p.okBar, p.fails, p.rest = item.pt.BarEndMS, 0, 0
	}
	if item.late {
		if rec.Status == advice.StatusOK {
			p.put(p.expire(rec.ID, strat.ProposalTimeout, "the next bar came before the answer"))
		}
		return // counted when it was missed
	}
	switch {
	case rec.Status == advice.StatusOK:
		p.status.Answered++
		if answer.Reason != "" {
			p.status.None++
			p.refuse(answer.Reason)
		}
	case !rec.Sent:
		if rec.Status == advice.StatusError {
			p.status.LastError = rec.Error
		}
		p.refuse(answer.Reason)
	default:
		p.status.Failed++
		p.status.LastError = rec.Error
		p.refuse(answer.Reason)
		p.trip(rec)
	}
}

// trip opens the breaker after failures in a row. Only calls that were sent are counted, one per bar, and a bar
// with an answer has none: a model that is slow for a busy bar is not a broken one. p.mu is held.
func (p *Proposer) trip(rec advice.Record) {
	switch {
	case rec.Status == advice.StatusOverBudget || rec.Status == advice.StatusAbandoned:
		return
	case rec.BarEndMS == p.okBar || rec.BarEndMS == p.failBar:
		return
	}
	p.failBar = rec.BarEndMS
	if p.fails++; p.fails < proposeFailures {
		return
	}
	p.fails = 0
	p.rest = min(max(2*p.rest, proposeRestMin), proposeRestMax)
	p.status.Breaker, p.status.BreakerUntilMS = BreakerFailing, p.o.Clock()+p.rest.Milliseconds()
	log.Warn("ai_advice.propose: questions keep failing, not asking for a while", zap.Duration("rest", p.rest), zap.String("last", rec.Error))
}

// record writes what is queued until the context ends, then what is left, so that a replay of the recording opens
// nothing the run did not.
func (p *Proposer) record() {
	defer close(p.done)
	for {
		select {
		case w := <-p.writes:
			p.run(w)
			continue
		case <-p.ctx.Done():
		}
		break
	}
	p.workers.Wait()
	for len(p.work) > 0 {
		item := <-p.work
		p.decline(context.WithoutCancel(p.ctx), item, advice.StatusAbandoned, codeShutdown)
	}
	p.mu.Lock()
	for ticket, item := range p.items {
		if side := item.side(); side != "" && !item.delivered {
			p.put(p.expire(item.record.ID, codeUndelivered, "the run ended before the next bar"))
			item.late = true
		}
		p.retire(ticket)
	}
	p.mu.Unlock()
	for len(p.writes) > 0 {
		p.run(<-p.writes)
	}
}

func (p *Proposer) run(w write) {
	defer func() {
		if cause := recover(); cause != nil {
			_ = goroutine.Panicked("runtime.advice propose records", cause)
		}
	}()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(p.ctx), storeWait)
	defer cancel()
	if err := w(ctx); err != nil {
		log.Warn("ai_advice.propose: cannot record", zap.Error(err))
	}
}
