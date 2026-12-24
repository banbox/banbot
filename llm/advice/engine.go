package advice

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sync"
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
	ModelEntry string // configuration entry name of the model
	Budget     Budget // required with a Backend
	// PriceInUSD and PriceOutUSD are USD per million tokens, used to charge calls whose cost is unknown.
	// Both must be positive when Budget.USDPerDay is set.
	PriceInUSD, PriceOutUSD float64
	PostureTTL              time.Duration // validity of a posture, and the longest a pushed one may ask for
	MaxTokens               int           // answer limit of a call, default 4096 (thinking may count against it)
	Clock                   func() time.Time
	NewID                   func(time.Time) string // unique record IDs, default ULID
}

// Engine asks the model, validates the answer and records it. It is safe for concurrent use.
type Engine struct {
	o  Options
	mu sync.Mutex // makes the budget check and the reservation one step for stores that cannot
}

// defaultMaxTokens leaves room for models that spend thinking tokens from the answer limit; a small cap
// cuts the answer, which is then invalid.
const defaultMaxTokens = 4096

// reserver is a Store that checks the budget and writes the pending record in one transaction, which
// also holds across processes sharing the file.
type reserver interface {
	reserve(Record, Budget) (bool, error)
}

// NewEngine validates the options and marks records left pending by an earlier process as abandoned;
// their reservations stay charged.
func NewEngine(o Options) (*Engine, error) {
	switch {
	case o.Store == nil:
		return nil, errors.New("advice: a store is required")
	case o.Mode != ModeShadow && o.Mode != ModePaper && o.Mode != ModePush:
		return nil, fmt.Errorf("advice: unknown mode %q", o.Mode)
	case o.PostureTTL <= 0:
		return nil, errors.New("advice: posture TTL must be positive")
	case o.Backend != nil && (o.Budget.CallsPerDay <= 0 || o.Budget.TokensPerDay <= 0):
		return nil, errors.New("advice: daily call and token budgets must be positive")
	case !(o.Budget.USDPerDay >= 0):
		return nil, errors.New("advice: the daily USD budget must not be negative")
	case o.Budget.USDPerDay > 0 && !(o.PriceInUSD > 0 && o.PriceOutUSD > 0):
		return nil, errors.New("advice: a USD budget needs the model prices")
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
	if _, err := o.Store.Abandon(); err != nil {
		return nil, fmt.Errorf("advice: abandon pending decisions: %w", err)
	}
	return &Engine{o: o}, nil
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
// returned only after its record is stored; if the store fails, the record returned may not be stored.
func (e *Engine) Ask(ctx context.Context, pt Point, p Prompt, s Snapshot, b Bounds, deadline time.Time) (rec Record, v Verdict) {
	defer func() {
		if r := recover(); r != nil {
			err := goroutine.Panicked("llm/advice ask", r)
			rec.Status, rec.Error, rec.Verdict, v = StatusError, redact(err.Error()), Verdict{}, Verdict{}
		}
	}()
	rec = e.newRecord(pt, e.o.Mode)
	rec.PromptID, rec.PromptVersion, rec.ModelEntry = p.ID, p.Version, e.o.ModelEntry
	rec.System, rec.SystemHash = p.System, hashHex([]byte(p.System))
	rec.ExpiresAtMS = deadline.UnixMilli()

	user, schema, err := e.prepare(&rec, p, s, b)
	if err != nil {
		return e.refuse(rec, StatusError, err), Verdict{}
	}
	wait := deadline.Sub(e.o.Clock())
	if wait <= 0 {
		return e.refuse(rec, StatusExpired, errors.New("deadline passed before the call")), Verdict{}
	}
	ok, err := e.reserve(&rec, e.reservation(p.System, user, schema))
	if err != nil {
		rec.Status, rec.Error, rec.Charge = StatusError, redact(err.Error()), Usage{}
		log.Error("advice: cannot record a decision, not asking", zap.Error(err))
		return rec, Verdict{}
	}
	if !ok {
		rec.Charge = Usage{}
		return e.refuse(rec, StatusOverBudget, errors.New("daily budget used up")), Verdict{}
	}

	reply, status, err := e.call(ctx, p.System, user, schema, wait)
	e.account(&rec, reply)
	if status == "" {
		status, v, err = judge(rec.Kind, reply, b)
		if e.o.Clock().After(deadline) {
			status, v, err = StatusTimeout, Verdict{}, errors.New("answer arrived after the deadline")
		}
	}
	rec.Status, rec.Verdict = status, v
	if err != nil {
		rec.Error = redact(err.Error())
	}
	e.stamp(&rec)
	if rec.Kind == KindPosture {
		rec.ExpiresAtMS = rec.VisibleAtMS + e.o.PostureTTL.Milliseconds()
	}
	if err := e.o.Store.Finish(rec); err != nil {
		log.Error("advice: cannot store a decision, dropping its verdict", zap.Error(err))
		rec.Status, rec.Error, rec.Verdict = StatusError, redact(err.Error()), Verdict{}
		return rec, Verdict{}
	}
	return rec, v
}

func (e *Engine) newRecord(pt Point, mode Mode) Record {
	now := e.o.Clock()
	return Record{ID: e.o.NewID(now), SchemaVersion: SchemaVersion, Point: pt, Key: pt.Key(), Mode: mode,
		AskedMS: now.UnixMilli(), Status: StatusPending, Effect: EffectNone}
}

// prepare builds the user message and the schema of a request.
func (e *Engine) prepare(rec *Record, p Prompt, s Snapshot, b Bounds) (string, json.RawMessage, error) {
	schema, ok := Schema(rec.Kind)
	switch {
	case !ok:
		return "", nil, fmt.Errorf("unknown kind %q", rec.Kind)
	case p.ID == "" || p.Version == "" || p.System == "":
		return "", nil, errors.New("incomplete prompt")
	case e.o.Backend == nil:
		return "", nil, errors.New("no model backend")
	}
	frozen, err := s.Freeze()
	if err != nil {
		return "", nil, err
	}
	rec.MarketHash, rec.AccountHash = frozen.MarketHash, frozen.AccountHash
	msg := userMessage{Bounds: b, Data: frozen.JSON}
	d := &msg.Decision
	d.Kind, d.Instrument, d.TimeFrame, d.Side, d.Tag = rec.Kind, rec.Instrument, rec.TimeFrame, rec.Side, rec.Tag
	data, err := canonical(msg)
	if err != nil {
		return "", nil, fmt.Errorf("encode request: %w", err)
	}
	rec.InputJSON = string(data)
	return rec.InputJSON, schema, nil
}

// refuse stores a decision that was never sent to the model.
func (e *Engine) refuse(rec Record, status Status, cause error) Record {
	err := e.o.Store.Begin(rec)
	rec.Status, rec.Error = status, redact(cause.Error())
	e.stamp(&rec)
	if err == nil {
		err = e.o.Store.Finish(rec)
	}
	if err != nil {
		log.Error("advice: cannot store a decision", zap.Error(err))
	}
	return rec
}

func (e *Engine) stamp(rec *Record) {
	rec.AnsweredMS = e.o.Clock().UnixMilli()
	rec.LatencyMS = max(rec.AnsweredMS-rec.AskedMS, 0)
	rec.VisibleAtMS = rec.AnsweredMS
}

// inputTokens estimates the tokens of a request whose usage is unknown.
func inputTokens(system, user string, schema []byte) int64 {
	return int64(len(system)+len(user)+len(schema))/3 + 1
}

func (e *Engine) cost(in, out int64) float64 {
	return (float64(in)*e.o.PriceInUSD + float64(out)*e.o.PriceOutUSD) / 1e6
}

func (e *Engine) reservation(system, user string, schema []byte) Usage {
	in, out := inputTokens(system, user, schema), int64(e.o.MaxTokens)
	return Usage{Calls: 1, Tokens: in + out, USD: e.cost(in, out)}
}

// reserve writes the pending record if the budget of its day allows the call.
func (e *Engine) reserve(rec *Record, next Usage) (bool, error) {
	rec.Charge = next
	if s, ok := e.o.Store.(reserver); ok {
		return s.reserve(*rec, e.o.Budget)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	used, err := e.o.Store.Usage(dayStartMS(rec.AskedMS))
	if err != nil {
		return false, err
	}
	if e.o.Budget.exceededBy(used, next) {
		return false, nil
	}
	return true, e.o.Store.Begin(*rec)
}

func dayStartMS(ms int64) int64 {
	const day = 24 * 60 * 60 * 1000
	return ms - ms%day
}

// call runs the backend and stops waiting at the deadline. A non-empty status reports a failed call.
func (e *Engine) call(ctx context.Context, system, user string, schema json.RawMessage, wait time.Duration) (Reply, Status, error) {
	ctx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	type result struct {
		reply Reply
		err   error
	}
	done := make(chan result, 1)
	backend, maxTokens := e.o.Backend, e.o.MaxTokens
	goroutine.Detached("llm/advice call", func() {
		var res result
		defer func() { done <- res }()
		defer goroutine.Capture("llm/advice call", &res.err)
		res.reply, res.err = backend.Call(ctx, system, user, schema, maxTokens)
	})
	var res result
	select {
	case res = <-done:
	case <-ctx.Done():
		res.err = ctx.Err()
	}
	switch ctxErr := ctx.Err(); {
	case goroutine.IsPanic(res.err):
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

// account copies the reply into the record and replaces the reservation with what was really used.
func (e *Engine) account(rec *Record, r Reply) {
	rec.Model = r.Model
	rec.ResponseText, rec.ResponseTruncated = truncateBytes(r.Text, maxAnswerBytes)
	if r.UsageKnown && r.InTokens >= 0 && r.OutTokens >= 0 {
		in, out := r.InTokens, r.OutTokens
		rec.InTokens, rec.OutTokens, rec.UsageKnown = &in, &out, true
		rec.Charge.Tokens = int64(in) + int64(out)
		rec.Charge.USD = e.cost(int64(in), int64(out))
	}
	if r.CostUSD != nil && finite(*r.CostUSD) && *r.CostUSD >= 0 {
		cost := *r.CostUSD
		rec.CostUSD, rec.Charge.USD = &cost, cost
	}
}

// judge turns a delivered reply into a status and verdict.
func judge(kind Kind, r Reply, b Bounds) (Status, Verdict, error) {
	switch r.StopReason {
	case "stop":
	case "refusal":
		return StatusRefused, Verdict{}, errors.New("the model refused")
	default:
		return StatusInvalid, Verdict{}, fmt.Errorf("incomplete answer, stop reason %q", r.StopReason)
	}
	_, v, err := Validate(kind, []byte(r.Text), b)
	if err != nil {
		return StatusInvalid, Verdict{}, err
	}
	return StatusOK, v, nil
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

// Push validates and records a pushed posture. It does not count against the budget, which limits the
// engine's own calls. The record is returned for Timeline.Put; on error there is no verdict to use.
func (e *Engine) Push(p PushedPosture) (Record, Verdict, error) {
	if p.Policy == "" || p.Instrument == "" {
		return Record{}, Verdict{}, errors.New("advice: policy and instrument are required")
	}
	if p.TTL < time.Millisecond || p.TTL > e.o.PostureTTL {
		return Record{}, Verdict{}, fmt.Errorf("advice: ttl must be above 0 and at most %s", e.o.PostureTTL)
	}
	rec := e.newRecord(Point{Kind: KindPosture, Policy: p.Policy, Account: p.Account, Instrument: p.Instrument}, ModePush)
	rec.BarEndMS = rec.AskedMS
	rec.Key, rec.SourceRef = rec.Point.Key(), p.SourceRef
	e.account(&rec, Reply{Text: string(p.Answer), Model: p.Model, InTokens: p.InTokens, OutTokens: p.OutTokens,
		UsageKnown: p.UsageKnown, CostUSD: p.CostUSD})
	rec.Charge = Usage{}
	if err := e.o.Store.Begin(rec); err != nil {
		return Record{}, Verdict{}, fmt.Errorf("advice: store pushed posture: %w", err)
	}
	_, v, invalid := Validate(KindPosture, p.Answer, Bounds{})
	rec.Status, rec.Verdict = StatusOK, v
	if invalid != nil {
		rec.Status, rec.Error = StatusInvalid, redact(invalid.Error())
	}
	e.stamp(&rec)
	rec.ExpiresAtMS = rec.VisibleAtMS + p.TTL.Milliseconds()
	if err := e.o.Store.Finish(rec); err != nil {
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

// redact removes credentials from error text before it is stored.
func redact(s string) string {
	for _, r := range [][2]string{
		{`(?i)(bearer\s+)[^\s"']+`, "${1}[redacted]"},
		{`(?i)((?:api[_-]?key|apikey|token|secret|password|signature|authorization)["']?\s*[:=]\s*["']?)[^\s"'&,}]+`, "${1}[redacted]"},
		{`sk-[A-Za-z0-9_\-]{6,}`, "[redacted]"},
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
