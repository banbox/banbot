package strat

import (
	"maps"
	"math"
	"regexp"
	"strings"

	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	utils2 "github.com/banbox/banexg/utils"

	"github.com/banbox/banbot/core"
)

// An AI-proposed entry is one a strategy asks a model for: Propose at the close of a bar, OnProposal with the answer
// before the next one, EnterProposal to take it. The model picks a direction, a fraction of the maximum size and a
// stop price; code builds everything else and checks those three again. No answer, or a bad one, opens nothing.

// ProposalBars is the number of closed bars a proposal is asked about; a job with fewer cannot ask.
const ProposalBars = 48

const (
	maxProposalFacts = 16
	maxProposalValid = 3
	// stopDistSlack forgives the float rounding of a stop at exactly a distance limit, as llm/advice does
	stopDistSlack = 1e-12
)

// Reasons a proposal brought no entry that the engine decides. The others come from whoever answers.
const (
	ProposalDisabled      = "disabled"    // proposals are off or the run cannot use them
	ProposalNotCovered    = "not_covered" // ai_advice does not cover the job
	ProposalWrongPhase    = "wrong_phase" // not in the main bar callback of the job
	ProposalWarmup        = "warmup"
	ProposalBadSpec       = "bad_spec"
	ProposalPositionOpen  = "position_open" // the job has an order or a queued entry
	ProposalInFlight      = "in_flight"     // the job waits for a proposal already
	ProposalPaused        = "entries_paused"
	ProposalNoData        = "no_data" // fewer than ProposalBars closed bars with prices
	ProposalTooLarge      = "input_too_large"
	ProposalModelNone     = "model_none"
	ProposalMiss          = "miss" // a backtest replay: the recording has no answer
	ProposalTimeout       = "timeout"
	ProposalStaleBar      = "stale_bar" // the answer or the entry comes too late
	ProposalStalePrice    = "stale_price"
	ProposalRescaled      = "price_rescaled" // prices were adjusted since the question
	ProposalBarExpired    = "bar_expired"    // the bar arrived too late to be traded
	ProposalShadow        = "shadow"         // recorded, never acted on
	ProposalUsed          = "used"
	ProposalError         = "error"
	proposalActionNone    = "none"
	proposalCommandPrefix = "advice/propose/"
)

// ProposeSpec is what a strategy allows one proposal to do.
type ProposeSpec struct {
	Sides Side // Long, Short, or Both (the zero value) for either
	// SizeRate caps the entry at this share of the job's normal stake, (0,1]; 0 is 1.
	SizeRate float64
	// MinStopDist and MaxStopDist bound the distance of the stop from the price, as a share of it:
	// 0 < min <= max < 1. Both are required.
	MinStopDist, MaxStopDist float64
	Tag                      string // entry tag, required; it is not sent to the model
	// Facts are extra numbers the model may see: at most 16, keys of 1 to 40 letters, digits and underscores.
	Facts map[string]float64
	// ValidBars is how many bars after the question the proposal can still be entered, 0 is 1, at most 3.
	ValidBars int
}

// Proposal is the answer to one Propose. Only the engine makes one that EnterProposal takes.
type Proposal struct {
	job            *StratJob
	ticket, record string
	action, reason string
	note, tag      string
	ratio, stop    float64
	sizeRate       float64
	minDist        float64
	maxDist        float64
	validBars      int
	askedBar       int
	askedTime      int64 // open time of the bar of the question
	factor         float64
	used           *bool // shared by copies of the value, so that a copy cannot be entered again
}

// Action is "long", "short" or "none".
func (p *Proposal) Action() string {
	if p == nil || p.action == "" {
		return proposalActionNone
	}
	return p.action
}

// Reason says why Action is "none", as a stable code; "" otherwise.
func (p *Proposal) Reason() string {
	if p == nil {
		return ""
	}
	return p.reason
}

// Ratio is the share of the maximum size the model chose, (0,1]; 0 without an entry.
func (p *Proposal) Ratio() float64 {
	if p == nil {
		return 0
	}
	return p.ratio
}

// StopPrice is the stop the model chose, 0 without an entry.
func (p *Proposal) StopPrice() float64 {
	if p == nil {
		return 0
	}
	return p.stop
}

// Note is the model's reason text. It is untrusted.
func (p *Proposal) Note() string {
	if p == nil {
		return ""
	}
	return p.note
}

// ProposalOpt is an optional part of EnterProposal. None changes the size, the stop, the leverage or the price.
type ProposalOpt struct {
	takeProfit             float64
	stopTag, takeProfitTag string
}

// ProposalTakeProfit sets the take-profit price of the entry.
func ProposalTakeProfit(price float64) ProposalOpt { return ProposalOpt{takeProfit: price} }

// ProposalExitTag names the exits of the stop and of the take-profit of the entry; "" keeps the default.
func ProposalExitTag(stop, takeProfit string) ProposalOpt {
	return ProposalOpt{stopTag: stop, takeProfitTag: takeProfit}
}

// ProposalAsk is what the host is asked: plain values, taken from the job's closed bars, oldest first.
type ProposalAsk struct {
	Tag                      string
	Side                     string // "long" or "short" when only one is allowed, else ""
	MinStopDist, MaxStopDist float64
	RefPrice                 float64 // close of the newest bar
	Closes, Highs, Lows      []float64
	Volumes                  []float64
	Facts                    map[string]float64
}

// ProposalAnswer is what the host answers to a ticket. A Reason means no entry, whatever the rest says.
type ProposalAnswer struct {
	Side        string // "long" or "short"
	Ratio, Stop float64
	RecordID    string // decision record behind the answer
	Note        string
	Reason      string
}

// ProposalHost is an optional extension of Host. A host without it answers no proposal. All methods are called on the
// trading goroutine and must answer from memory.
type ProposalHost interface {
	// CheckProposal says why the job cannot propose at all, "" when it can.
	CheckProposal(job *StratJob) string
	// AskProposal takes a question. An empty ticket is a refusal with its reason; a ticket means that exactly one
	// TakeProposal follows.
	AskProposal(job *StratJob, ask ProposalAsk) (ticket, reason string)
	// TakeProposal is the answer to a ticket; ready false means that none arrived in time.
	TakeProposal(job *StratJob, ticket string) (answer ProposalAnswer, ready bool)
	// ResolveProposal checks the answer of a ticket again at the price now.
	ResolveProposal(job *StratJob, ticket string, refPrice float64) ProposalAnswer
	// DropProposal tells the port that the answer of a ticket was not entered, and why.
	DropProposal(job *StratJob, ticket, reason string)
}

// Where a job is relative to its proposals.
type proposalPhase uint8

const (
	proposalClosed   proposalPhase = iota
	proposalInBar                  // the main bar callback: Propose and EnterProposal
	proposalInAnswer               // OnProposal: EnterProposal
)

// jobProposals is the proposal state of a job; nil until a strategy with OnProposal sees a bar.
type jobProposals struct {
	phase   proposalPhase
	warm    bool
	expired bool
	barTime int64   // open time of the current bar
	factor  float64 // its adjustment factor
	pending *Proposal
}

var proposalFactKey = regexp.MustCompile(`^[a-z0-9_]{1,40}$`)

// proposalSpec checks a spec and returns it with its defaults.
func proposalSpec(spec ProposeSpec) (ProposeSpec, string, bool) {
	side := ""
	switch spec.Sides {
	case Both:
	case Long:
		side = "long"
	case Short:
		side = "short"
	default:
		return spec, "", false
	}
	if spec.SizeRate == 0 {
		spec.SizeRate = 1
	}
	if spec.ValidBars == 0 {
		spec.ValidBars = 1
	}
	ok := spec.SizeRate > 0 && spec.SizeRate <= 1 && spec.ValidBars >= 1 && spec.ValidBars <= maxProposalValid &&
		spec.MinStopDist > 0 && spec.MinStopDist <= spec.MaxStopDist && spec.MaxStopDist < 1 &&
		strings.TrimSpace(spec.Tag) != "" && len(spec.Facts) <= maxProposalFacts
	for key, value := range spec.Facts {
		ok = ok && proposalFactKey.MatchString(key) && finiteFloat(value)
	}
	return spec, side, ok
}

func finiteFloat(f float64) bool { return !math.IsNaN(f) && !math.IsInf(f, 0) }

// Propose asks for an entry on the bar that just closed. ok false means that nothing was asked and reason says why;
// every accepted question is answered once by OnProposal, before the next bar callback. Only the main bar callback of
// a closed, non-warm-up bar may ask, and it never blocks: the answer comes with a later bar.
func (s *StratJob) Propose(spec ProposeSpec) (ok bool, reason string) {
	if s.planning() || s.Strat == nil || s.Strat.OnProposal == nil {
		return false, ProposalDisabled
	}
	host, has := s.host().(ProposalHost)
	if !has {
		return false, ProposalDisabled
	}
	if reason = host.CheckProposal(s); reason != "" {
		return false, reason
	}
	p := s.prop
	switch {
	case s.IsWarmUp() || p != nil && p.warm:
		return false, ProposalWarmup
	case p == nil || p.phase != proposalInBar:
		return false, ProposalWrongPhase
	}
	spec, side, good := proposalSpec(spec)
	switch {
	case !good:
		return false, ProposalBadSpec
	case s.holdsOrders():
		return false, ProposalPositionOpen
	case p.pending != nil:
		return false, ProposalInFlight
	}
	ask, good := s.proposalBars()
	if !good {
		return false, ProposalNoData
	}
	ask.Tag, ask.Side, ask.MinStopDist, ask.MaxStopDist = spec.Tag, side, spec.MinStopDist, spec.MaxStopDist
	ask.Facts = maps.Clone(spec.Facts)
	ticket, reason := host.AskProposal(s, ask)
	if ticket == "" {
		if reason == "" {
			reason = ProposalError
		}
		return false, reason
	}
	p.pending = &Proposal{job: s, ticket: ticket, tag: spec.Tag, sizeRate: spec.SizeRate, minDist: spec.MinStopDist,
		maxDist: spec.MaxStopDist, validBars: spec.ValidBars, askedBar: s.Env.BarNum, used: new(bool), askedTime: p.barTime, factor: p.factor}
	return true, ""
}

// holdsOrders reports an order or a queued entry of the job.
func (s *StratJob) holdsOrders() bool {
	state := s.executionState()
	state.Mu.Lock()
	defer state.Mu.Unlock()
	return len(s.entrys) > 0 || len(s.longOrders) > 0 || len(s.shortOrders) > 0
}

// proposalBars copies the newest ProposalBars closed bars of the job.
func (s *StratJob) proposalBars() (ask ProposalAsk, ok bool) {
	env := s.Env
	if env == nil || env.Close == nil || env.High == nil || env.Low == nil || env.Volume == nil || env.BarNum < ProposalBars {
		return ask, false
	}
	column := func(get func(int) float64, positive bool) []float64 {
		out := make([]float64, ProposalBars)
		for i := range out {
			v := get(ProposalBars - 1 - i)
			if !finiteFloat(v) || positive && v <= 0 {
				return nil
			}
			out[i] = v
		}
		return out
	}
	ask.Closes, ask.Highs, ask.Lows = column(env.Close.Get, true), column(env.High.Get, true), column(env.Low.Get, true)
	ask.Volumes = column(env.Volume.Get, false)
	if ask.Closes == nil || ask.Highs == nil || ask.Lows == nil || ask.Volumes == nil {
		return ask, false
	}
	ask.RefPrice = ask.Closes[ProposalBars-1]
	return ask, true
}

// proposalBar is the part of BeforeBar for proposals: it remembers the bar and hands over a waiting answer.
func (s *StratJob) proposalBar(timeMS int64, factor float64, warm bool) {
	p := s.prop
	if p == nil {
		p = &jobProposals{}
		s.prop = p
	}
	p.phase, p.barTime, p.factor, p.warm = proposalClosed, timeMS, factor, warm
	expired := p.expired
	p.expired = false
	// an answer is for a later bar: the same bar delivered again changes nothing
	if warm || p.pending == nil || timeMS <= p.pending.askedTime {
		return
	}
	s.deliverProposal(p, expired)
}

// deliverProposal answers the pending question of the job through OnProposal.
func (s *StratJob) deliverProposal(p *jobProposals, expired bool) {
	out := p.pending
	p.pending = nil
	host, ok := s.host().(ProposalHost)
	if !ok {
		return
	}
	answer, ready := host.TakeProposal(s, out.ticket)
	out.record, out.note = answer.RecordID, answer.Note
	switch {
	case !ready:
		out.reason = ProposalTimeout
	case expired:
		out.reason = ProposalBarExpired
	case out.factor != p.factor:
		out.reason = ProposalRescaled
	case s.barsSince(out, p) > out.validBars:
		out.reason = ProposalStaleBar
	case answer.Reason != "":
		out.reason = answer.Reason
	case !usableProposal(answer):
		out.reason = ProposalError
	default:
		out.action, out.ratio, out.stop = answer.Side, answer.Ratio, answer.Stop
	}
	if out.reason != "" {
		host.DropProposal(s, out.ticket, out.reason)
	}
	p.phase = proposalInAnswer
	defer func() { p.phase = proposalClosed }()
	s.Strat.OnProposal(s, out)
}

func usableProposal(a ProposalAnswer) bool {
	return (a.Side == "long" || a.Side == "short") && a.Ratio > 0 && a.Ratio <= 1 && finiteFloat(a.Stop) && a.Stop > 0
}

// barsSince is how many bars the current bar is after the one the question was asked on: the bars the job saw, or
// the bars of the calendar when data is missing, whichever is more.
func (s *StratJob) barsSince(out *Proposal, p *jobProposals) int {
	bars := s.Env.BarNum - out.askedBar
	if tfMS := int64(utils2.TFToSecs(s.TimeFrame)) * 1000; tfMS > 0 && s.Ins != nil {
		bars = max(bars, s.Ins.Calendar().Bind(tfMS).Count(out.askedTime, p.barTime))
	}
	return bars
}

// EnterProposal queues the entry of a proposal. It takes nothing from the model but the direction, the ratio and the
// stop price, and checks the last two against the price now. The size is the job's normal stake x SizeRate x ratio,
// the order a limit at the close of the current bar that lasts one bar. A proposal is entered at most once; an error
// starts with "proposal: " and a reason code.
func (s *StratJob) EnterProposal(prop *Proposal, opts ...ProposalOpt) *errs.Error {
	host, has := s.host().(ProposalHost)
	refuse := func(reason string) *errs.Error {
		// an answer of this job that could still be entered is now refused; the port records why
		if has && prop != nil && prop.job == s && prop.action != "" && reason != ProposalUsed && reason != ProposalWrongPhase {
			host.DropProposal(s, prop.ticket, reason)
		}
		return errs.NewMsgNoStack(errs.CodeParamInvalid, "proposal: %s", reason)
	}
	switch {
	case !has:
		return refuse(ProposalDisabled)
	case prop == nil || prop.job != s || prop.ticket == "" || prop.used == nil:
		return refuse(ProposalBadSpec)
	case *prop.used:
		return refuse(ProposalUsed)
	case prop.action == "":
		if prop.reason == "" {
			return refuse(ProposalWrongPhase) // not answered yet
		}
		return refuse(prop.reason)
	}
	p := s.prop
	switch {
	case s.IsWarmUp() || p == nil || p.warm:
		return refuse(ProposalWarmup)
	case p.phase == proposalClosed:
		return refuse(ProposalWrongPhase)
	case p.factor != prop.factor:
		return refuse(ProposalRescaled)
	case s.barsSince(prop, p) > prop.validBars:
		return refuse(ProposalStaleBar)
	case p.barTime <= prop.askedTime || s.barsSince(prop, p) < 1:
		return refuse(ProposalWrongPhase) // not on the bar of the question
	case s.holdsOrders():
		return refuse(ProposalPositionOpen)
	}
	short := prop.action == "short"
	side, dir := banexg.OdSideBuy, 1.0
	if short {
		side, dir = banexg.OdSideSell, -1.0
	}
	ref := s.Env.Close.Get(0)
	answer := host.ResolveProposal(s, prop.ticket, ref)
	if answer.Reason != "" {
		return refuse(answer.Reason)
	}
	// the price the entry is expected at, as openOrder resolves a limit
	enter := ref
	if cur := s.currentPrice(side); cur > 0 {
		enter = limitEnterPrice(ref, cur, dir)
	}
	within := func(price, minDist float64) bool {
		dist := (price - answer.Stop) * dir
		return dist > 0 && dist >= (minDist-stopDistSlack)*price && dist <= (prop.maxDist+stopDistSlack)*price
	}
	if !usableProposal(answer) || answer.Side != prop.action || !finiteFloat(ref) || ref <= 0 ||
		!within(ref, prop.minDist) || !within(enter, 0) {
		return refuse(ProposalStalePrice)
	}
	ratio := min(prop.ratio, answer.Ratio)
	req := &EnterReq{Tag: prop.tag, Short: short, Log: true, OrderType: core.OrderTypeLimit, Limit: ref, StopBars: 1,
		StopLoss: answer.Stop, LegalCost: s.Strat.GetStakeAmount(s) * prop.sizeRate * ratio,
		CommandID: proposalCommandPrefix + prop.record, proposal: prop.ticket}
	applyProposalOpts(req, opts)
	if req.LegalCost > 0 && finiteFloat(req.LegalCost) {
		s.capCostByVolume(req, enter)
	}
	if !(req.LegalCost > 0) || !finiteFloat(req.LegalCost) {
		// a request without a size would be read as one of the default size
		return refuse(RejectRoundsToZero)
	}
	*prop.used = true
	return s.submitEntryFrom(req, false)
}

func applyProposalOpts(req *EnterReq, opts []ProposalOpt) {
	for _, o := range opts {
		if o.takeProfit != 0 {
			req.TakeProfit = o.takeProfit
		}
		if o.stopTag != "" {
			req.StopLossTag = o.stopTag
		}
		if o.takeProfitTag != "" {
			req.TakeProfitTag = o.takeProfitTag
		}
	}
}

// ExpireProposal marks the bar that is about to be delivered as too late to trade on: a waiting answer is handed
// over as bar_expired. Call it before BeforeBar.
func (e JobEngine) ExpireProposal() {
	if p := e.job.prop; p != nil && p.pending != nil {
		p.expired = true
	}
}
