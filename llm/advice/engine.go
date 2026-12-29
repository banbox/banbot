package advice

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// Backend makes one structured model call. It must honour ctx; the engine stops waiting at the deadline
// whether it does or not.
type Backend interface {
	Call(ctx context.Context, system, user string, schema json.RawMessage, maxTokens int) (Reply, error)
}

// CallError is a Backend error that says what happened. Its text is stored and shown.
type CallError struct {
	Code string // stable, such as unauthorized
	// Free means that the provider cannot have processed the request, so that it costs nothing: the reservation is
	// released. Leave it false when in doubt.
	Free bool
	Err  error
}

func (e *CallError) Error() string { return e.Code + ": " + e.Err.Error() }
func (e *CallError) Unwrap() error { return e.Err }

// Reply is the result of a Backend call. StopReason is "stop" for a complete answer, "length" for a cut
// one and "refusal" for a refusal; an answer with any other reason is not read. InTokens includes cached
// input tokens.
type Reply struct {
	Text, Model, StopReason string
	InTokens, OutTokens     int
	UsageKnown              bool
	CostUSD                 *float64 // nil = unknown
}

// Options configures an Engine.
type Options struct {
	Backend    Backend // nil = only pushed postures; Ask then fails
	Store      Store
	Mode       Mode
	Identity   string // of the run, stored with every record; "" = the store has a single user
	ModelEntry string // configuration entry name of the model
	Budget     Budget // required with a Backend
	// PriceInUSD and PriceOutUSD are USD per million tokens, used to charge calls whose cost is unknown.
	// Both must be positive when Budget.USDPerDay is set.
	PriceInUSD, PriceOutUSD float64
	PostureTTL              time.Duration // validity of a posture, and the longest a pushed one may ask for
	MaxTokens               int           // answer limit of a call, default 4096 (thinking may count against it)
	Clock                   func() time.Time
	NewID                   func(time.Time) string // unique record IDs, default ULID
	Secrets                 []string               // exact strings, such as API keys, removed from errors and logs
}

// Engine asks the model, validates the answer and records it. It is safe for concurrent use.
type Engine struct {
	o           Options
	storeFailed atomic.Int64 // records whose final write failed twice
	mu          sync.Mutex
	last        int64 // latest timestamp handed out, see nowMS
	lead        int64 // latest timestamp of the run that was too far ahead of the clock to go on from
}

const (
	// defaultMaxTokens leaves room for models that spend thinking tokens from the answer limit; a small cap
	// cuts the answer, which is then invalid.
	defaultMaxTokens = 4096
	// reserveOverhead covers the tokens a provider adds around a request.
	reserveOverhead = 1024
	// maxUsageTokens and maxCostUSD bound what one call can sensibly report.
	maxUsageTokens = 10_000_000
	maxCostUSD     = 1e6
	// storeGrace bounds the writes that must still happen after a deadline, and startup work.
	storeGrace     = 2 * time.Second
	maxModelBytes  = 200
	maxSourceBytes = 256
	// MaxClockLeadMS is how far ahead of the clock a stored record may be and still count. A larger lead means that the
	// clock was wrong when it was stored: going on from it would hold every deadline up until the clock is there.
	MaxClockLeadMS = 60 * 1000
)

var errClockWentBack = errors.New("the clock was set back while this was decided")

// NewEngine validates the options, marks records left pending by an earlier process as abandoned (their
// reservations stay charged) and continues the timestamps of the run.
func NewEngine(ctx context.Context, o Options) (*Engine, error) {
	if err := checkOptions(o); err != nil {
		return nil, err
	}
	if o.MaxTokens <= 0 {
		o.MaxTokens = defaultMaxTokens
	}
	if o.Clock == nil {
		o.Clock = time.Now
	}
	if o.NewID == nil {
		o.NewID = newULID
	}
	o.Secrets = slices.Clone(o.Secrets)
	e := &Engine{o: o}
	ctx, cancel := context.WithTimeout(ctx, storeGrace)
	defer cancel()
	if _, err := o.Store.Abandon(ctx); err != nil {
		return nil, fmt.Errorf("advice: abandon pending decisions: %w", err)
	}
	latest := o.Clock().UnixMilli() + MaxClockLeadMS
	for _, to := range []int64{0, latest + 1} {
		newest, err := o.Store.List(ctx, Query{Identity: o.Identity, ToMS: to, Newest: true, Limit: 1})
		if err != nil {
			return nil, fmt.Errorf("advice: read the newest decision: %w", err)
		}
		if len(newest) == 0 {
			break
		}
		if e.last = newest[0].AskedMS; e.last <= latest {
			break
		}
		e.lead, e.last = e.last, 0
	}
	return e, nil
}

// StoreFailures counts the decisions whose final write failed, also when repeated. No verdict of theirs was used.
func (e *Engine) StoreFailures() int64 { return e.storeFailed.Load() }

// ClockLeadMS is how far the records of the run are ahead of the clock, 0 up to MaxClockLeadMS. The clock went back.
func (e *Engine) ClockLeadMS() int64 {
	now := e.o.Clock().UnixMilli()
	e.mu.Lock()
	defer e.mu.Unlock()
	if lead := max(e.last, e.lead) - now; lead > MaxClockLeadMS {
		return lead
	}
	return 0
}

func checkOptions(o Options) error {
	switch {
	case o.Store == nil:
		return errors.New("advice: a store is required")
	case o.Mode != ModeShadow && o.Mode != ModePaper && o.Mode != ModePush:
		return fmt.Errorf("advice: unknown mode %q", o.Mode)
	case o.PostureTTL < time.Millisecond:
		return errors.New("advice: posture TTL must be positive")
	case o.PostureTTL > MaxPostureTTL:
		return fmt.Errorf("advice: posture TTL must be at most %s", MaxPostureTTL)
	case o.Backend != nil && (o.Budget.CallsPerDay <= 0 || o.Budget.TokensPerDay <= 0):
		return errors.New("advice: daily call and token budgets must be positive")
	case !(o.Budget.USDPerDay >= 0):
		return errors.New("advice: the daily USD budget must not be negative")
	case o.Budget.USDPerDay > 0 && !(o.PriceInUSD > 0 && o.PriceOutUSD > 0):
		return errors.New("advice: a USD budget needs the model prices")
	}
	return nil
}

// nowMS is the clock, except that it does not go back by up to MaxClockLeadMS. A clock that goes back further was wrong
// before: holding on to its time would let every deadline pass until the clock is there again.
func (e *Engine) nowMS() int64 {
	now := e.o.Clock().UnixMilli()
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.last-now > MaxClockLeadMS {
		log.Warn("advice: the clock was set back, going on from its time", zap.Int64("lead_ms", e.last-now))
		e.lead, e.last = max(e.lead, e.last), now
	}
	e.last = max(e.last, now)
	return e.last
}

type userMessage struct {
	Decision struct {
		Kind       Kind   `json:"kind"`
		Instrument string `json:"instrument"`
		TimeFrame  string `json:"timeframe,omitempty"`
		Side       string `json:"side,omitempty"`
		Tag        string `json:"tag,omitempty"`
	} `json:"decision"`
	Bounds Bounds          `json:"bounds"`
	Data   json.RawMessage `json:"data"`
}

// Ask asks the model about one decision point and returns the stored record and the verdict. It never
// panics and does not retry. Every failure returns the zero Verdict with a Status saying why. A verdict is
// returned only if its record was stored before the deadline. Ask returns by the deadline, plus at most two
// short graces for recording a failure.
func (e *Engine) Ask(ctx context.Context, pt Point, p Prompt, s Snapshot, b Bounds, deadline time.Time) (Record, Verdict) {
	return e.ask(ctx, pt, p, s, b, deadline, e.o.Budget)
}

// AskWithin is Ask under a limit for this one question: of limit and Options.Budget the smaller counts, field by field
// (a USDPerDay of 0 is no limit). The check stays atomic with the reservation.
func (e *Engine) AskWithin(ctx context.Context, pt Point, p Prompt, s Snapshot, b Bounds, deadline time.Time, limit Budget) (Record, Verdict) {
	limit.CallsPerDay = min(limit.CallsPerDay, e.o.Budget.CallsPerDay)
	limit.TokensPerDay = min(limit.TokensPerDay, e.o.Budget.TokensPerDay)
	if cap := e.o.Budget.USDPerDay; cap > 0 && (limit.USDPerDay <= 0 || limit.USDPerDay > cap) {
		limit.USDPerDay = cap
	}
	return e.ask(ctx, pt, p, s, b, deadline, limit)
}

func (e *Engine) ask(ctx context.Context, pt Point, p Prompt, s Snapshot, b Bounds, deadline time.Time, budget Budget) (rec Record, v Verdict) {
	defer func() {
		if r := recover(); r != nil {
			msg := e.panicked(r)
			rec.Status, rec.Error, rec.Verdict, v = StatusError, msg, Verdict{}, Verdict{}
		}
	}()
	rec = e.newRecord(pt, e.o.Mode)
	rec.PromptID, rec.PromptVersion, rec.ModelEntry = p.ID, p.Version, e.o.ModelEntry
	rec.System, rec.SystemHash = p.System, hashHex([]byte(p.System))
	deadlineMS := deadline.UnixMilli()
	rec.ExpiresAtMS = deadlineMS

	user, schema, err := e.prepare(&rec, p, s, b)
	if err != nil {
		return e.refuse(ctx, rec, StatusError, err), Verdict{}
	}
	if ctx.Err() != nil {
		return e.refuse(ctx, rec, StatusAbandoned, ctx.Err()), Verdict{}
	}
	wait := e.until(deadlineMS)
	if wait <= 0 {
		return e.refuse(ctx, rec, StatusExpired, errors.New("deadline passed before the call")), Verdict{}
	}
	ok, err := e.reserve(ctx, &rec, e.reservation(p.System, user, schema), budget, wait)
	if err != nil {
		rec.Status, rec.Error, rec.Charge = StatusError, e.redact(err.Error()), Usage{}
		log.Error("advice: cannot record a decision, not asking", zap.String("error", rec.Error))
		return rec, Verdict{}
	}
	if !ok {
		rec.Charge = Usage{}
		return e.refuse(ctx, rec, StatusOverBudget, errors.New("daily budget used up")), Verdict{}
	}

	// the reservation may have waited for the database, so the time left is taken again
	if wait = e.until(deadlineMS); wait <= 0 || ctx.Err() != nil {
		rec.Charge = Usage{}
		status, cause := StatusExpired, errors.New("deadline passed before the call")
		if ctx.Err() != nil {
			status, cause = StatusAbandoned, ctx.Err()
		}
		rec.Status, rec.Error = status, e.redact(cause.Error())
		rec.setReason("", cause)
		rec.AnsweredMS = e.nowMS()
		return e.finish(ctx, rec, deadlineMS)
	}
	rec.Sent = true
	reply, status, err := e.call(ctx, p.System, user, schema, wait)
	var code string
	usageErr := e.account(&rec, reply)
	rec.AnsweredMS = e.nowMS()
	switch {
	case status != "":
	case rec.AnsweredMS < rec.AskedMS:
		status, err = StatusExpired, errClockWentBack
	case rec.AnsweredMS >= deadlineMS:
		status, err = StatusTimeout, errors.New("answer arrived after the deadline")
	case usageErr != nil:
		status, err = StatusError, usageErr
	default:
		status, v, rec.Reason, err = judge(rec.Kind, reply, b)
		if status == StatusInvalid && reply.StopReason != "stop" {
			code = CodeIncomplete
		}
	}
	rec.Status, rec.Verdict = status, v
	if err != nil {
		rec.Error = e.redact(err.Error())
	}
	if failed := (*CallError)(nil); errors.As(err, &failed) {
		rec.ErrorCode = failed.Code
		if failed.Free {
			rec.Charge, rec.CostUSD = Usage{}, new(float64)
		}
	}
	if err != nil {
		rec.setReason(code, err)
	}
	return e.finish(ctx, rec, deadlineMS)
}

// until is the time left before a deadline.
func (e *Engine) until(deadlineMS int64) time.Duration {
	return time.Duration(deadlineMS-e.nowMS()) * time.Millisecond
}

func (e *Engine) reserve(ctx context.Context, rec *Record, next Usage, budget Budget, wait time.Duration) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	rec.Charge = next
	return e.o.Store.Reserve(ctx, *rec, budget)
}

// detach keeps a record writable after the caller cancelled: what happened must still be stored.
func detach(ctx context.Context, limit time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), limit)
}

// expireLate turns a usable record into an expired one, in place.
func expireLate(r *Record) {
	if r.Status == StatusOK {
		r.Status, r.Verdict, r.Error = StatusExpired, Verdict{}, "stored after the deadline"
		r.setReason("", nil)
	}
}

// finish stores the outcome. A verdict counts only if it is stored before the deadline, by the same
// comparison replay uses (visible_at < expires_at); otherwise the stored row is not ok either.
func (e *Engine) finish(ctx context.Context, rec Record, deadlineMS int64) (Record, Verdict) {
	write := func() error {
		limit := storeGrace
		if rec.Status == StatusOK {
			if left := e.until(deadlineMS); left > 0 {
				limit = left
			} else {
				expireLate(&rec)
			}
		}
		wctx, cancel := detach(ctx, limit)
		defer cancel()
		return e.o.Store.Finish(wctx, &rec, func(r *Record) { // runs inside the write transaction
			r.VisibleAtMS = e.nowMS()
			r.LatencyMS = max(r.AnsweredMS-r.AskedMS, 0)
			if r.VisibleAtMS >= deadlineMS || r.VisibleAtMS < r.AnsweredMS {
				expireLate(r)
			}
			if r.Kind == KindPosture && r.Status == StatusOK {
				r.ExpiresAtMS = r.VisibleAtMS + e.o.PostureTTL.Milliseconds()
			}
		})
	}
	err := write()
	if err != nil {
		err = write()
	}
	if err != nil {
		cause := e.redact(err.Error())
		log.Error("advice: cannot store a decision, dropping its verdict", zap.String("id", rec.ID), zap.String("error", cause))
		kept := rec
		if kept.Status == StatusOK { // nobody acted on it, so the record must not allow it
			kept.Status, kept.Error = StatusError, "not stored: "+cause
			kept.setReason("", nil)
		}
		e.unstored(kept)
		rec.Status, rec.Error, rec.Verdict = StatusError, cause, Verdict{}
		return rec, Verdict{}
	}
	if rec.Status == StatusOK && e.nowMS() >= deadlineMS { // the commit itself crossed the deadline
		expireLate(&rec)
		ectx, ecancel := detach(ctx, storeGrace)
		defer ecancel()
		if err := e.o.Store.Expire(ectx, rec.ID, rec.Error); err != nil {
			log.Error("advice: cannot mark a late decision as expired", zap.String("id", rec.ID),
				zap.String("error", e.redact(err.Error())))
		}
	}
	return rec, rec.Verdict
}

// NotAskedPrefix starts the error of a record that NotAsked wrote.
const NotAskedPrefix = "not asked: "

// NotAsked records that a point was passed over before anything was asked, so that a replay of the run does not take
// it for a gap in the recording. It costs nothing.
func (e *Engine) NotAsked(ctx context.Context, pt Point, why string) {
	rec := e.newRecord(pt, e.o.Mode)
	rec.InputJSON = "{}"
	e.refuse(ctx, rec, StatusOverBudget, errors.New(NotAskedPrefix+why))
}

func (e *Engine) newRecord(pt Point, mode Mode) Record {
	now := e.nowMS()
	return Record{ID: e.o.NewID(time.UnixMilli(now)), SchemaVersion: SchemaVersion, Point: pt, Identity: e.o.Identity, Key: pt.Key(),
		Mode: mode, AskedMS: now, Status: StatusPending, Effect: EffectNone}
}

// checkInput cross-checks the point, prompt and bounds before anything is spent.
func checkInput(pt Point, p Prompt, b Bounds) error {
	switch {
	case !knownKind(pt.Kind):
		return fmt.Errorf("unknown kind %q", pt.Kind)
	case !pt.validText() || pt.Policy == "" || pt.Instrument == "":
		return errors.New("point needs a valid UTF-8 policy and instrument")
	case p.ID != string(pt.Kind) || p.Version == "" || p.System == "":
		return errors.New("prompt is incomplete or of another kind")
	}
	side := func(s string) bool { return s == SideLong || s == SideShort }
	switch pt.Kind {
	case KindEntry, KindExit:
		if !side(pt.Side) || pt.Side != b.Side {
			return errors.New("point and bounds need the same side")
		}
		return checkStopInput(pt.Kind, b)
	case KindPropose:
		if err := checkStopInput(pt.Kind, b); err != nil {
			return err
		}
		if b.Side != "" && !side(b.Side) || pt.Side != "" && pt.Side != b.Side || !(finite(b.RefPrice) && b.RefPrice > 0) {
			return errors.New("bounds of a proposal need a price and a side that matches the point")
		}
		return checkStopRange(b)
	}
	return nil
}

// prepare builds the user message and the schema of a request.
func (e *Engine) prepare(rec *Record, p Prompt, s Snapshot, b Bounds) (string, json.RawMessage, error) {
	if err := checkInput(rec.Point, p, b); err != nil {
		return "", nil, err
	}
	schema, ok := Schema(rec.Kind)
	if !ok || e.o.Backend == nil {
		return "", nil, errors.New("no schema or model backend")
	}
	frozen, err := s.Freeze()
	if err != nil {
		return "", nil, err
	}
	rec.MarketHash, rec.AccountHash = frozen.MarketHash, frozen.AccountHash
	msg := userMessage{Bounds: b, Data: frozen.JSON}
	d := &msg.Decision
	d.Kind, d.Instrument, d.TimeFrame, d.Side, d.Tag = rec.Kind, rec.Instrument, rec.TimeFrame, rec.Side, rec.Tag
	if rec.Kind.Class() != BudgetPosture { // a tag is free text of a strategy; it stays in the record
		d.Tag = ""
	}
	data, err := canonical(msg)
	if err != nil {
		return "", nil, fmt.Errorf("encode request: %w", err)
	}
	rec.InputJSON = string(data)
	return rec.InputJSON, schema, nil
}

// Estimate is the most a call for this point is expected to use, what Ask reserves before it calls.
func (e *Engine) Estimate(pt Point, p Prompt, s Snapshot, b Bounds) (Usage, error) {
	rec := Record{Point: pt}
	user, schema, err := e.prepare(&rec, p, s, b)
	if err != nil {
		return Usage{}, err
	}
	return e.reservation(p.System, user, schema), nil
}

// Decline records a decision that code made without asking the model, for the point Ask would have been called
// for: a full queue or an open breaker, say. Nothing is charged. The record carries the input, so that a replay
// finds it and repeats the "no" instead of reporting a miss. code is the reason, see ReasonCode. Declining
// cannot yield a verdict: a status other than a failure is recorded as StatusError.
func (e *Engine) Decline(ctx context.Context, pt Point, p Prompt, s Snapshot, b Bounds, deadline time.Time,
	status Status, code string) Record {
	rec := e.newRecord(pt, e.o.Mode)
	rec.PromptID, rec.PromptVersion, rec.ModelEntry = p.ID, p.Version, e.o.ModelEntry
	rec.System, rec.SystemHash = p.System, hashHex([]byte(p.System))
	rec.ExpiresAtMS = deadline.UnixMilli()
	switch status {
	case StatusOK, StatusPending, "":
		status = StatusError
	}
	if _, _, err := e.prepare(&rec, p, s, b); err != nil {
		return e.refuse(ctx, rec, StatusError, err)
	}
	return e.refuseCode(ctx, rec, status, code, errors.New("not asked"))
}

// refuse stores a decision that was never sent to the model.
func (e *Engine) refuse(ctx context.Context, rec Record, status Status, cause error) Record {
	return e.refuseCode(ctx, rec, status, "", cause)
}

func (e *Engine) refuseCode(ctx context.Context, rec Record, status Status, code string, cause error) Record {
	pending, begun := rec, false
	rec.Status, rec.Error = status, e.redact(cause.Error())
	rec.setReason(code, cause)
	rec.AnsweredMS = e.nowMS()
	stamp := func(r *Record) {
		r.VisibleAtMS = e.nowMS()
		r.LatencyMS = max(r.AnsweredMS-r.AskedMS, 0)
	}
	write := func() error {
		wctx, cancel := detach(ctx, storeGrace)
		defer cancel()
		if !begun {
			if err := e.o.Store.Begin(wctx, pending); err != nil {
				return err
			}
			begun = true
		}
		return e.o.Store.Finish(wctx, &rec, stamp)
	}
	err := write()
	if err != nil {
		err = write()
	}
	if err != nil {
		log.Error("advice: cannot store a decision", zap.String("id", rec.ID), zap.String("error", e.redact(err.Error())))
		if begun {
			e.unstored(rec)
		} else {
			e.storeFailed.Add(1) // there is no pending row to complete
		}
	}
	return rec
}

// unstored counts a record whose final write failed and leaves it to the store to write later.
func (e *Engine) unstored(rec Record) {
	e.storeFailed.Add(1)
	rec.Verdict = Verdict{}
	rec.VisibleAtMS = e.nowMS()
	rec.LatencyMS = max(rec.AnsweredMS-rec.AskedMS, 0)
	e.o.Store.KeepUnstored(rec)
}

// reservation is the most a call is expected to use: a token is at least one byte of the request, plus
// what the provider adds, plus the whole answer limit.
func (e *Engine) reservation(system, user string, schema []byte) Usage {
	in := int64(len(system)+len(user)+len(schema)) + reserveOverhead
	out := int64(e.o.MaxTokens)
	return Usage{Calls: 1, Tokens: in + out, USD: e.cost(in, out)}
}

func (e *Engine) cost(in, out int64) float64 {
	return (float64(in)*e.o.PriceInUSD + float64(out)*e.o.PriceOutUSD) / 1e6
}

// call runs the backend and stops waiting at the deadline. A non-empty status reports a failed call.
func (e *Engine) call(ctx context.Context, system, user string, schema json.RawMessage, wait time.Duration) (Reply, Status, error) {
	ctx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	type result struct {
		reply    Reply
		err      error
		panicked bool
	}
	done := make(chan result, 1)
	backend, maxTokens := e.o.Backend, e.o.MaxTokens
	goroutine.Detached("llm/advice call", func() {
		var res result
		defer func() { done <- res }()
		defer func() {
			// recovered here: the launcher would log the panic value, which may hold a credential
			if r := recover(); r != nil {
				res.err, res.panicked = fmt.Errorf("backend panicked: %s", e.panicked(r)), true
			}
		}()
		res.reply, res.err = backend.Call(ctx, system, user, schema, maxTokens)
	})
	var res result
	select {
	case res = <-done:
	case <-ctx.Done():
		res.err = ctx.Err()
	}
	switch ctxErr := ctx.Err(); {
	case res.panicked:
		return res.reply, StatusError, res.err
	case errors.Is(ctxErr, context.DeadlineExceeded):
		return res.reply, StatusTimeout, context.DeadlineExceeded
	case errors.Is(ctxErr, context.Canceled):
		return res.reply, StatusAbandoned, context.Canceled
	case errors.Is(res.err, context.DeadlineExceeded):
		return res.reply, StatusTimeout, res.err
	case res.err != nil:
		return res.reply, StatusError, res.err
	}
	return res.reply, "", nil
}

// panicked logs a recovered panic with its value redacted and returns that text.
func (e *Engine) panicked(value any) string {
	msg := e.redact(fmt.Sprint(value))
	log.Error("advice: recovered a panic", zap.String("panic", msg), zap.ByteString("stack", debug.Stack()))
	return msg
}

// charge replaces the reservation with the reported counts. No input tokens means the provider did not
// count: the reservation stays, unless the output alone is larger.
func (e *Engine) charge(rec *Record, in, out int) {
	if in == 0 {
		rec.Charge.Tokens = max(rec.Charge.Tokens, int64(out))
		return
	}
	rec.InTokens, rec.OutTokens, rec.UsageKnown = &in, &out, true
	rec.Charge.Tokens = int64(in) + int64(out)
	rec.Charge.USD = e.cost(int64(in), int64(out))
}

// account copies the reply into the record and replaces the reservation with what was really used. It
// reports counts no call can have; the record is then charged conservatively.
func (e *Engine) account(rec *Record, r Reply) (err error) {
	rec.Model, _ = truncateBytes(strings.Map(func(c rune) rune { // named by a provider
		if invisible(c) {
			return -1
		}
		return c
	}, r.Model), maxModelBytes)
	rec.ResponseText, rec.ResponseTruncated = truncateBytes(r.Text, maxAnswerBytes)
	reserved := rec.Charge
	if r.UsageKnown {
		if r.InTokens < 0 || r.OutTokens < 0 {
			return errors.New("negative token usage")
		}
		if r.InTokens > maxUsageTokens || r.OutTokens > maxUsageTokens {
			err = errors.New("absurd token usage")
		}
		e.charge(rec, min(r.InTokens, maxUsageTokens), min(r.OutTokens, maxUsageTokens))
	}
	if r.CostUSD == nil {
		return err
	}
	cost := *r.CostUSD
	if !(cost >= 0 && cost <= maxCostUSD) {
		return errors.New("absurd call cost")
	}
	rec.CostUSD = &cost
	if !rec.UsageKnown {
		cost = max(cost, reserved.USD)
	}
	rec.Charge.USD = cost
	return err
}

// judge turns a delivered reply into a status, verdict and reason.
func judge(kind Kind, r Reply, b Bounds) (Status, Verdict, string, error) {
	switch r.StopReason {
	case "stop":
	case "refusal":
		return StatusRefused, Verdict{}, "", errors.New("the model refused")
	default:
		return StatusInvalid, Verdict{}, "", fmt.Errorf("incomplete answer, stop reason %q", r.StopReason)
	}
	a, v, err := Validate(kind, []byte(r.Text), b)
	if err != nil {
		return StatusInvalid, Verdict{}, "", err
	}
	return StatusOK, v, a.Reason, nil
}

// PushedPosture is a posture computed outside the engine.
type PushedPosture struct {
	Policy, Account, Instrument string
	Answer                      json.RawMessage // same form and rules as a model answer
	TTL                         time.Duration
	Model                       string
	InTokens, OutTokens         int
	UsageKnown                  bool
	CostUSD                     *float64
	SourceRef                   string
}

// Pushed is a recorded pushed posture and what it did to the one of the same source it took the place of.
type Pushed struct {
	Record
	ReplacedID string // of the posture that was in force until then, "" for none
	Looser     bool   // it allows a larger new position on some side than the replaced one
}

// Push validates and records a pushed posture. It does not count against the budget, which limits the
// engine's own calls. The record is returned for Timeline.Put; on error there is no verdict to use. A
// shadow engine records pushed postures as shadow, too.
func (e *Engine) Push(ctx context.Context, p PushedPosture) (Record, Verdict, error) {
	mode := ModePush
	if e.o.Mode == ModeShadow {
		mode = ModeShadow
	}
	pt := Point{Kind: KindPosture, Policy: p.Policy, Account: p.Account, Instrument: p.Instrument}
	switch {
	case !pt.validText() || p.Policy == "" || p.Instrument == "":
		return Record{}, Verdict{}, errors.New("advice: a valid policy and instrument are required")
	case p.TTL < time.Millisecond || p.TTL > e.o.PostureTTL:
		return Record{}, Verdict{}, fmt.Errorf("advice: ttl must be above 0 and at most %s", e.o.PostureTTL)
	case len(p.SourceRef) > maxSourceBytes:
		return Record{}, Verdict{}, fmt.Errorf("advice: source ref exceeds %d bytes", maxSourceBytes)
	case !PlainText(p.Model) || !PlainText(p.SourceRef):
		return Record{}, Verdict{}, errors.New("advice: model and source ref must be plain text")
	}
	rec := e.newRecord(pt, mode)
	rec.BarEndMS = rec.AskedMS
	rec.Key, rec.SourceRef = rec.Point.Key(), p.SourceRef
	usageErr := e.account(&rec, Reply{Text: string(p.Answer), Model: p.Model, InTokens: p.InTokens,
		OutTokens: p.OutTokens, UsageKnown: p.UsageKnown, CostUSD: p.CostUSD})
	rec.Charge = Usage{}
	ctx, cancel := context.WithTimeout(ctx, storeGrace)
	defer cancel()
	if err := e.o.Store.Begin(ctx, rec); err != nil {
		return Record{}, Verdict{}, fmt.Errorf("advice: store pushed posture: %w", err)
	}
	a, v, invalid := Validate(KindPosture, p.Answer, Bounds{})
	if invalid == nil {
		invalid = usageErr
	}
	rec.Status, rec.Verdict, rec.Reason = StatusOK, v, a.Reason
	if invalid != nil {
		rec.Status, rec.Verdict, rec.Reason, rec.Error = StatusInvalid, Verdict{}, "", e.redact(invalid.Error())
		v = Verdict{}
	}
	rec.AnsweredMS = e.nowMS()
	err := e.o.Store.Finish(ctx, &rec, func(r *Record) {
		r.VisibleAtMS = e.nowMS()
		r.LatencyMS = max(r.AnsweredMS-r.AskedMS, 0)
		r.ExpiresAtMS = r.VisibleAtMS + p.TTL.Milliseconds()
		if r.Status == StatusOK && (r.AnsweredMS < r.AskedMS || r.VisibleAtMS < r.AnsweredMS) {
			r.Status, r.Verdict, r.Error = StatusExpired, Verdict{}, errClockWentBack.Error()
			v, invalid = Verdict{}, fmt.Errorf("advice: %w, push again", errClockWentBack)
		}
	})
	if err != nil {
		return Record{}, Verdict{}, fmt.Errorf("advice: store pushed posture: %w", err)
	}
	return rec, v, invalid
}

func truncateBytes(s string, limit int) (string, bool) {
	if len(s) <= limit {
		return s, false
	}
	for limit > 0 && !utf8.RuneStart(s[limit]) {
		limit--
	}
	return s[:limit], true
}

// redact removes credentials from error text before it is stored or logged: first the configured secrets
// exactly, then what looks like one.
func (e *Engine) redact(s string) string {
	for _, secret := range e.o.Secrets {
		if len(secret) >= 4 {
			s = strings.ReplaceAll(s, secret, "[redacted]")
		}
	}
	return redact(s)
}

func redact(s string) string {
	for _, r := range [][2]string{
		{`(?i)\b(bearer|basic|token)(\s+)[A-Za-z0-9._~+/=\-]{6,}`, "${1}${2}[redacted]"},
		// name=value, "name": "value" also with escaped quotes, and ?key=value
		{`(?i)((?:api[_-]?key|key|token|secret|password|passwd|signature|authorization|cookie)[\\"']*\s*[:=]\s*[\\"']*)[^\s"'\\&,}]+`, "${1}[redacted]"},
		{`(?i)((?:x-)?api-key\s+)[^\s"',}]+`, "${1}[redacted]"},
		{`sk-[A-Za-z0-9_\-]{6,}`, "[redacted]"},
		{`[A-Za-z0-9_\-]{16,}\.[A-Za-z0-9_\-]{10,}(\.[A-Za-z0-9_\-]+)?`, "[redacted]"}, // id.secret keys and JWTs
		{`://[^/\s@]+@`, "://[redacted]@"},
	} {
		s = regexp.MustCompile(r[0]).ReplaceAllString(s, r[1])
	}
	s, _ = truncateBytes(s, 500)
	return s
}

// newULID returns a 26-character ULID: 48 bits of milliseconds and 80 random bits.
func newULID(now time.Time) string {
	var id [16]byte
	ms := uint64(now.UnixMilli())
	for i := range 6 {
		id[i] = byte(ms >> (40 - 8*i))
	}
	_, _ = rand.Read(id[6:]) // never fails
	const alphabet = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
	var out [26]byte
	var acc, bits uint
	bits = 2 // 130 output bits for 128 input bits
	pos := 0
	for _, c := range id {
		acc, bits = acc<<8|uint(c), bits+8
		for bits >= 5 {
			bits -= 5
			out[pos] = alphabet[acc>>bits&31]
			pos++
		}
	}
	return string(out[:])
}
