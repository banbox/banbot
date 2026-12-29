package signal

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/banbox/banbot/script"
	"github.com/banbox/cron/v3"
)

// Replay evaluates a rule over history on a runner of its own with a virtual clock. It is always a dry run: state,
// limits and events live in memory and nothing reaches a sink or a notification channel.

var replayTimeout = 30 * time.Second

// replayStillLoading marks a test whose bars did not arrive within the limit; they are cached as they come.
const replayStillLoading = "historical data is still loading: run the test again in a minute"

const (
	maxReplayEvaluations = 5000
	maxReplayEvents      = 1000
	maxReplayErrors      = 20
	maxReplayBars        = 20000
	maxReplayTimeFrames  = 5
	replayOrderID        = 1
)

type barKey struct{ symbol, tf string }

// windowBars serves preloaded bars.
type windowBars map[barKey][]map[string]any

func barTime(row map[string]any) int64 {
	t, _ := row["time"].(int64)
	return t
}

// upTo returns the number of rows that open at or before open.
func upTo(rows []map[string]any, open int64) int {
	return sort.Search(len(rows), func(i int) bool { return barTime(rows[i]) > open })
}

func (w windowBars) ClosedBars(_ context.Context, pair, tf string, open int64, limit int) ([]map[string]any, error) {
	rows := w[barKey{pair, tf}]
	n := upTo(rows, open)
	if n == 0 || barTime(rows[n-1]) != open {
		return nil, ErrDataNotReady
	}
	return rows[max(0, n-limit):n], nil
}

type replayer struct {
	bars     windowBars
	priceTF  map[string]string // symbol -> finest loaded timeframe
	now      int64
	pos      *script.Position
	closed   bool
	notFunds bool
}

// price is the close of the last finished bar of symbol.
func (p *replayer) price(symbol string) (float64, map[string]any) {
	tf := p.priceTF[symbol]
	if tf == "" {
		return 0, nil
	}
	tfMS, _ := TFMillis(tf)
	rows := p.bars[barKey{symbol, tf}]
	n := upTo(rows, p.now-tfMS)
	if n == 0 {
		return 0, nil
	}
	c, _ := number(rows[n-1]["close"])
	return c, rows[n-1]
}

func (p *replayer) Ticker(_ context.Context, q script.MarketQuery) (script.Ticker, error) {
	c, _ := p.price(q.Symbol)
	if c <= 0 {
		return script.Ticker{}, &script.ScriptError{Kind: "data_missing", Message: "replay has no price for " + q.Symbol}
	}
	return script.Ticker{Last: c, Bid: c, Ask: c, TS: p.now}, nil
}

func (p *replayer) Funding(context.Context, script.MarketQuery) (*script.Funding, error) {
	p.notFunds = true
	return nil, nil
}

func (p *replayer) Positions(context.Context, string) ([]map[string]any, error) {
	if p.pos == nil || p.closed || p.pos.EnterAt > p.now {
		return []map[string]any{}, nil
	}
	pos := *p.pos
	if c, _ := p.price(pos.Symbol); c > 0 {
		rate := (c - pos.EnterPrice) / pos.EnterPrice
		if pos.Short {
			rate = -rate
		}
		pos.ProfitRate = &rate
		pos.Profit = rate * pos.EnterPrice * pos.Amount
	}
	return []map[string]any{pos.Map()}, nil
}

func (p *replayer) Orders(context.Context, map[string]any) ([]map[string]any, error) {
	return nil, errors.New("replay has no order history")
}

func (p *replayer) Balance(context.Context, string) (map[string]any, error) {
	return nil, errors.New("replay has no balance")
}

type replayStep struct {
	at     int64
	kind   TriggerKind
	symbol string
	tf     string
	change string
}

// Replay runs in.Spec over [FromMS, ToMS].
func Replay(ctx context.Context, in ReplayInput) (*ReplayResult, error) {
	spec := in.Spec
	spec.Act.DryRun = true
	spec.Act.ExpiresMS = 0
	if spec.Prog == nil || in.Bars == nil || in.FromMS <= 0 || in.ToMS <= in.FromMS {
		return nil, errors.New("scriptsignal: replay needs a program, bars and a from_ms before to_ms")
	}
	tfs, pairs, err := resolveTriggers(spec)
	if err != nil {
		return nil, err
	}
	if len(pairs) > maxRuleSymbols || len(tfs) > maxReplayTimeFrames {
		return nil, fmt.Errorf("scriptsignal: replay covers at most %d symbols and %d timeframes", maxRuleSymbols, maxReplayTimeFrames)
	}
	// reading the bars (downloading them when the host has none yet) and running the script each get the time limit:
	// a first test on cold data is not cut off by its own download
	loadCtx, cancelLoad := context.WithTimeout(ctx, replayTimeout)
	defer cancelLoad()
	s := &simulation{ctx: loadCtx, in: in, spec: &spec, res: &ReplayResult{Hash: spec.Hash, Events: []Event{}},
		rp: &replayer{bars: windowBars{}, priceTF: map[string]string{}}, journal: &MemJournal{}}
	if pairs, err = s.synthesize(pairs); err != nil {
		return nil, err
	}
	if err = s.load(tfs, pairs); err != nil {
		if ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded) {
			s.res.Truncated = true
			s.res.Incomplete = append(s.res.Incomplete, replayStillLoading)
			return s.res, nil
		}
		return nil, err
	}
	if err = s.pricePosition(); err != nil {
		return nil, err
	}
	steps, err := s.plan(tfs, pairs)
	if err != nil {
		return nil, err
	}
	if len(tfs) > 0 {
		s.tf = tfs[0]
	}
	runCtx, cancelRun := context.WithTimeout(ctx, replayTimeout)
	defer cancelRun()
	s.ctx = runCtx
	if err = s.run(steps); err != nil {
		return nil, err
	}
	s.finish()
	return s.res, nil
}

type simulation struct {
	ctx     context.Context
	in      ReplayInput
	spec    *Spec
	res     *ReplayResult
	rp      *replayer
	journal *MemJournal
	runner  *Runner
	entry   *entry
	tf      string // timeframe of tick, cron and order calls
	closeBy string // why the synthetic position was closed
	seen    int
	noData  int // evaluations that found no data
}

// synthesize builds the position the rule watches and resolves a $positions scope to its symbol.
func (s *simulation) synthesize(pairs []string) ([]string, error) {
	sp, act := s.in.Position, s.spec.Act
	if len(pairs) == 1 && pairs[0] == PairsPositions {
		if sp == nil || sp.Symbol == "" {
			return nil, errors.New("scriptsignal: replaying a $positions rule needs position.symbol")
		}
		pairs = []string{sp.Symbol}
	}
	if sp == nil {
		return pairs, nil
	}
	if sp.EntryPrice < 0 || sp.Side != "long" && sp.Side != "short" {
		return nil, errors.New("scriptsignal: position needs side long|short and a non-negative entry_price")
	}
	symbol := sp.Symbol
	if symbol == "" {
		if len(pairs) != 1 {
			return nil, errors.New("scriptsignal: position.symbol is required with several symbols")
		}
		symbol = pairs[0]
	}
	strategy := act.Carrier
	if f := act.OrderFilter; f != nil && f.Strategy != "" {
		strategy = f.Strategy
	}
	at := sp.EntryAt
	if at <= 0 {
		at = s.in.FromMS
	}
	s.rp.pos = &script.Position{ID: replayOrderID, Symbol: symbol, Short: sp.Side == "short", Strategy: strategy,
		EnterPrice: sp.EntryPrice, EnterAt: at, Leverage: 1}
	s.res.Notes = append(s.res.Notes, "the position is synthetic: leverage 1, no fees, stops fill at their price")
	return pairs, nil
}

// pricePosition gives a position without an entry price the price at its entry time, and reports what was used.
func (s *simulation) pricePosition() error {
	pos := s.rp.pos
	if pos == nil {
		return nil
	}
	if pos.EnterPrice <= 0 {
		s.rp.now = pos.EnterAt
		c, _ := s.rp.price(pos.Symbol)
		if tf := s.rp.priceTF[pos.Symbol]; c <= 0 && tf != "" {
			rows := s.rp.bars[barKey{pos.Symbol, tf}]
			if len(rows) > 0 {
				c, _ = number(rows[0]["open"])
			}
		}
		if c <= 0 {
			s.res.Incomplete = append(s.res.Incomplete, "no price for the synthetic position on "+pos.Symbol)
			s.rp.pos = nil
			return nil
		}
		pos.EnterPrice = c
	}
	cost := s.spec.Act.MaxCost
	if cost <= 0 {
		cost = pos.EnterPrice
	}
	pos.Amount = cost / pos.EnterPrice
	s.res.Position = &SyntheticPosition{Symbol: pos.Symbol, Side: sideOf(pos.Short), EntryPrice: pos.EnterPrice, EntryAt: pos.EnterAt}
	return nil
}

// load reads every bar window once.
func (s *simulation) load(tfs, pairs []string) error {
	symbols := slices.Clone(pairs)
	if s.rp.pos != nil && !contains(symbols, s.rp.pos.Symbol) {
		symbols = append(symbols, s.rp.pos.Symbol)
	}
	for _, symbol := range symbols {
		for _, tf := range tfs {
			if err := s.window(symbol, tf); err != nil {
				return err
			}
		}
		if s.spec.Act.TickMS > 0 && !contains(tfs, "1m") {
			if err := s.window(symbol, "1m"); err != nil {
				return err
			}
		}
		if s.rp.priceTF[symbol] == "" {
			if err := s.window(symbol, "1h"); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *simulation) window(symbol, tf string) error {
	tfMS, err := TFMillis(tf)
	if err != nil {
		return err
	}
	last := alignTf(s.in.ToMS, tfMS) - tfMS
	n := int((last-alignTf(s.in.FromMS, tfMS))/tfMS) + min(max(s.spec.Meta.Warmup, 1), 1000) + 1
	if n <= 0 {
		return nil
	}
	if n > maxReplayBars {
		n, s.res.Truncated = maxReplayBars, true
	}
	rows, err := s.in.Bars.ClosedBars(s.ctx, symbol, tf, last, n)
	if err != nil && !errors.Is(err, ErrDataNotReady) {
		return fmt.Errorf("load %s %s: %w", symbol, tf, err)
	}
	if len(rows) < n {
		s.res.Truncated = true
	}
	// the test window itself (not the warmup before it) must be there; a few gaps of the venue are tolerated
	start := alignTf(s.in.FromMS, tfMS)
	want := min(int((last-start)/tfMS)+1, n)
	if got := len(rows) - upTo(rows, start-1); want > 0 && got*20 < want*19 {
		s.res.Incomplete = append(s.res.Incomplete, fmt.Sprintf("%s %s: %d of %d bars", symbol, tf, got, want))
	}
	s.rp.bars[barKey{symbol, tf}] = rows
	if cur := s.rp.priceTF[symbol]; cur == "" {
		s.rp.priceTF[symbol] = tf
	} else if curMS, _ := TFMillis(cur); tfMS < curMS {
		s.rp.priceTF[symbol] = tf
	}
	return nil
}

// plan lays out the calls, keeping the newest when there are too many.
func (s *simulation) plan(tfs, pairs []string) ([]replayStep, error) {
	steps, err := replaySteps(*s.spec, tfs, pairs, s.in, s.rp)
	if err != nil {
		return nil, err
	}
	if s.spec.Act.TickMS > 0 {
		s.res.Approximate = true
		s.res.Notes = append(s.res.Notes, "onTick ran on 1m bar closes; live ticks see intrabar prices")
	}
	if len(s.spec.Act.OrderEvents) > 0 && s.rp.pos == nil {
		s.res.Notes = append(s.res.Notes, "onOrder needs a synthetic position to fire")
	}
	limit := s.in.MaxEvaluations
	if limit <= 0 || limit > maxReplayEvaluations {
		limit = maxReplayEvaluations
	}
	if len(steps) > limit {
		steps, s.res.Truncated = steps[len(steps)-limit:], true
		s.res.Notes = append(s.res.Notes, fmt.Sprintf("only the newest %d evaluations of the window ran", limit))
	}
	return steps, nil
}

func (s *simulation) run(steps []replayStep) error {
	rp := s.rp
	r, err := New(Options{
		Clock: func() int64 { return rp.now }, TickInterval: -1, Reader: rp.bars, NewData: s.in.Data,
		Indicators: s.in.Indicators, Query: rp, Market: rp, Journal: s.journal, Managed: true,
		AccountLimits: &AccountLimits{}, Env: Env{DryRun: true}, DataWait: time.Millisecond, DataRetry: 2 * time.Millisecond,
	})
	if err != nil {
		return err
	}
	defer r.Stop()
	r.opt.DelayMS = 0 // bars are complete the moment they close
	r.onWould = func(in script.Intent) {
		s.count(in.Action, 1, 0, "")
		s.apply(in)
	}
	r.onRefused = func(in script.Intent, reason string) {
		if !s.rp.closed {
			s.count(in.Action, 0, 1, reason)
		}
	}
	s.runner = r
	s.entry = &entry{id: s.spec.ID, ctx: s.ctx, queued: map[string]bool{}, seen: map[string]bool{}, barRows: map[string]barCache{}}
	closedSent, called := false, map[string]bool{}
	for _, step := range steps {
		if s.ctx.Err() != nil {
			s.res.Truncated = true
			s.res.Notes = append(s.res.Notes, "stopped at the replay time limit")
			s.res.Incomplete = append(s.res.Incomplete, "stopped at the replay time limit")
			break
		}
		rp.now = step.at
		s.checkStop(step.at)
		if s.closeBy != "" && !closedSent {
			closedSent = true
			r.record(s.spec, Event{Kind: EventState, Level: "info", Symbol: rp.pos.Symbol, OrderID: replayOrderID,
				Message: "synthetic position closed: " + s.closeBy, Detail: map[string]any{"state": "closed", "stop": rp.pos.StopPrice}})
			called[OrderExitFill] = true
			s.order(OrderExitFill, step.at)
		}
		switch step.kind {
		case TriggerOrder:
			called[step.change] = true
			s.order(step.change, step.at)
		case TriggerBar:
			tfMS, _ := TFMillis(step.tf)
			s.call(job{kind: TriggerBar, pair: step.symbol, tf: step.tf, open: step.at - tfMS, end: step.at})
		case TriggerTick, TriggerCron:
			s.call(job{kind: step.kind, pair: step.symbol, tf: s.tf, end: step.at})
		}
	}
	// a rule whose callbacks the window never triggered still has to run once, or one waiting for a close could not
	// be tested at all
	if rp.pos != nil && s.res.Evaluations == 0 && s.ctx.Err() == nil {
		for _, change := range []string{OrderExitFill, OrderEnterRejected} {
			if !called[change] && contains(s.spec.Act.OrderEvents, change) {
				rp.now = s.in.ToMS
				s.res.Notes = append(s.res.Notes, "onOrder("+change+") was tried once at the end of the window")
				s.order(change, s.in.ToMS)
			}
		}
	}
	return nil
}

func (s *simulation) count(action string, accepted, refused int, reason string) {
	if s.res.Actions == nil {
		s.res.Actions = map[string]ActionCount{}
	}
	c := s.res.Actions[action]
	c.Accepted += accepted
	c.Refused += refused
	if reason != "" && len(c.Reasons) < actionReasonsMax && !contains(c.Reasons, reason) {
		c.Reasons = append(c.Reasons, reason)
	}
	s.res.Actions[action] = c
}

// apply moves the synthetic position as the rule asked.
func (s *simulation) apply(in script.Intent) {
	pos := s.rp.pos
	if pos == nil || s.rp.closed {
		return
	}
	switch {
	case in.Action == script.ActionSetStop && in.OrderID == replayOrderID:
		pos.StopPrice = in.Price
	case in.Action == script.ActionExit && (in.OrderID == replayOrderID || in.OrderID == 0 && in.Symbol == pos.Symbol):
		s.rp.closed, s.closeBy = true, "the rule closed it"
	}
}

// checkStop closes the synthetic position when the last finished bar reached its stop.
func (s *simulation) checkStop(at int64) {
	pos := s.rp.pos
	if pos == nil || s.rp.closed || pos.StopPrice <= 0 || pos.EnterAt >= at {
		return
	}
	_, bar := s.rp.price(pos.Symbol)
	if bar == nil || barTime(bar) < pos.EnterAt {
		return
	}
	low, _ := number(bar["low"])
	high, _ := number(bar["high"])
	if !pos.Short && low > 0 && low <= pos.StopPrice || pos.Short && high >= pos.StopPrice {
		s.rp.closed, s.closeBy = true, "its stop was hit"
	}
}

func (s *simulation) order(change string, at int64) {
	pos := *s.rp.pos
	if contains(s.spec.Act.OrderEvents, change) && s.spec.Act.OrderFilter.Match(pos.Strategy, pos.Short) {
		s.call(job{kind: TriggerOrder, pair: pos.Symbol, tf: s.tf, end: at,
			order: &OrderEvent{Account: s.spec.Act.Account, Change: change, Order: pos}})
	}
}

func (s *simulation) call(j job) {
	res := s.res
	start := time.Now()
	_, err := s.runner.run(s.entry, s.spec, j)
	res.MaxDurationMS = max(res.MaxDurationMS, time.Since(start).Milliseconds())
	var se *script.ScriptError
	if err != nil && errors.As(err, &se) && se.Kind == "data_missing" {
		s.noData++ // nothing was evaluated
	} else if se != nil && se.Starved {
		res.StarvedEvaluations++ // nothing was evaluated, and not by the script's fault
	} else {
		res.Evaluations++
		if err != nil && s.ctx.Err() == nil {
			msg := err.Error()
			if se != nil && se.Line > 0 {
				msg += fmt.Sprintf(" (line %d)", se.Line)
			}
			if len(res.Errors) < maxReplayErrors && !slices.Contains(res.Errors, msg) {
				res.Errors = append(res.Errors, msg)
			}
		}
	}
	events := s.journal.All()
	if slices.ContainsFunc(events[s.seen:], func(ev Event) bool {
		return ev.Kind == EventNotice || strings.HasPrefix(ev.Kind, "would_")
	}) {
		res.Fires++
	}
	s.seen = len(events)
}

func (s *simulation) finish() {
	if s.noData*20 > s.noData+s.res.Evaluations {
		s.res.Incomplete = append(s.res.Incomplete, fmt.Sprintf("%d evaluations had no data", s.noData))
	}
	if n := s.res.StarvedEvaluations; n > 0 {
		s.res.Incomplete = append(s.res.Incomplete, fmt.Sprintf("%d evaluations could not run: the host was too busy or a data read too slow", n))
	}
	if s.rp.notFunds {
		s.res.Notes = append(s.res.Notes, "funding rates have no history: ctx.data.funding returned null")
	}
	events := s.journal.All()
	if len(events) > maxReplayEvents {
		events, s.res.Truncated = events[len(events)-maxReplayEvents:], true
	}
	if len(events) > 0 {
		s.res.Events = events
	}
}

// replaySteps lays out every trigger of the window in time order.
func replaySteps(spec Spec, tfs, pairs []string, in ReplayInput, rp *replayer) ([]replayStep, error) {
	var steps []replayStep
	// keep the newest steps only, without building an unbounded list
	add := func(s replayStep) {
		steps = append(steps, s)
		if len(steps) > 8*maxReplayEvaluations {
			sort.SliceStable(steps, func(i, j int) bool { return steps[i].at < steps[j].at })
			steps = steps[len(steps)-2*maxReplayEvaluations:]
		}
	}
	onBar, _ := hasEntry(spec, script.EntryOnBar)
	if onBar {
		for _, tf := range tfs {
			tfMS, _ := TFMillis(tf)
			for _, symbol := range pairs {
				for _, row := range rp.bars[barKey{symbol, tf}] {
					if end := barTime(row) + tfMS; end > in.FromMS && end <= in.ToMS {
						add(replayStep{at: end, kind: TriggerBar, symbol: symbol, tf: tf})
					}
				}
			}
		}
	}
	if spec.Act.TickMS > 0 {
		interval := max(spec.Act.TickMS, 60_000)
		for _, symbol := range pairs {
			next := int64(0)
			for _, row := range rp.bars[barKey{symbol, "1m"}] {
				end := barTime(row) + 60_000
				if end > in.FromMS && end <= in.ToMS && end >= next {
					add(replayStep{at: end, kind: TriggerTick, symbol: symbol})
					next = end + interval
				}
			}
		}
	}
	if spec.Act.Cron != "" {
		sched, err := cron.NewParser(cron.Second|cron.Minute|cron.Hour|cron.Dom|cron.Month|cron.Dow|cron.Descriptor).Parse(spec.Act.Cron, time.UTC)
		if err != nil {
			return nil, fmt.Errorf("invalid cron %q: %w", spec.Act.Cron, err)
		}
		targets := pairs
		if len(targets) == 0 {
			targets = []string{""}
		}
		count := 0
		for t := sched.Next(time.UnixMilli(in.FromMS).UTC()); !t.IsZero() && t.UnixMilli() <= in.ToMS && count < 4*maxReplayEvaluations; t = sched.Next(t) {
			count++
			for _, symbol := range targets {
				add(replayStep{at: t.UnixMilli(), kind: TriggerCron, symbol: symbol})
			}
		}
	}
	if p := rp.pos; p != nil && p.EnterAt >= in.FromMS && p.EnterAt <= in.ToMS {
		add(replayStep{at: p.EnterAt, kind: TriggerOrder, change: OrderEnterFill})
	}
	// without any other trigger the stop is still walked bar by bar
	if p := rp.pos; p != nil && !onBar && spec.Act.TickMS == 0 && spec.Act.Cron == "" {
		tf := rp.priceTF[p.Symbol]
		tfMS, err := TFMillis(tf)
		if err != nil {
			return nil, err
		}
		for _, row := range rp.bars[barKey{p.Symbol, tf}] {
			if end := barTime(row) + tfMS; end > in.FromMS && end <= in.ToMS {
				add(replayStep{at: end})
			}
		}
	}
	sort.SliceStable(steps, func(i, j int) bool { return steps[i].at < steps[j].at })
	return steps, nil
}
