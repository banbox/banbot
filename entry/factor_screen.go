package entry

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/factor/screen"
)

// ScreenPreviewSchemaVersion is the schema_version of ScreenPreview (`screen --json`). Adding a field does not bump it.
const ScreenPreviewSchemaVersion = 1

// DefaultScreenLookbackDays is how many days of decisions a preview replay holds before the as-of time (after the
// warm-up lead of the plan) when the request names no start. The default start is aligned down to the decision grid
// of the policy (the decision period boundary at or before it).
const DefaultScreenLookbackDays = 30

// ErrNoScreen reports a factor policy without a `screen` section.
var ErrNoScreen = errors.New("the factor policy has no screen section")

// ErrNoDecision reports an as-of time before the first decision of the replay.
var ErrNoDecision = errors.New("no decision at or before the as-of time")

// Reasons of a NoDecisionError.
const (
	NoDecisionFromAfterAsOf    = "from_after_asof"    // the replay starts after the as-of time
	NoDecisionFromNotAligned   = "from_not_aligned"   // the replay start is not on a decision period boundary
	NoDecisionIncompleteInputs = "incomplete_inputs"  // every step of the window lacked complete input bars
	NoDecisionWindowHasNoData  = "window_no_decision" // aligned start, but no decision with a complete warm-up and data
)

// NoDecisionError is ErrNoDecision with the facts a caller needs to retry: the decision interval of the policy and the
// earliest usable start, a decision period boundary at or before both the requested start and the as-of time minus the
// warm-up lead of the plan. It matches ErrNoDecision with errors.Is.
type NoDecisionError struct {
	AsOfMS, FromMS int64
	IntervalMS     int64
	EarliestFromMS int64
	Reason         string
}

func (e *NoDecisionError) Error() string {
	msg := fmt.Sprintf("%v (%d): %s; the earliest usable start is %s (decision interval %dms)", ErrNoDecision, e.AsOfMS, e.Reason, rfc3339MS(e.EarliestFromMS), e.IntervalMS)
	if e.Reason == NoDecisionIncompleteInputs {
		msg += "; no step of the window had complete input bars, so a later start does not help: the decision timeframe is read " +
			"from its stored table (not built from smaller bars at read time); refresh it with `kline agg` after writing smaller timeframes, or download more history"
	}
	return msg
}

func (e *NoDecisionError) Unwrap() error { return ErrNoDecision }

// noDecision explains why the replay from fromMS holds no decision at or before asOf.
func noDecision(t sessionTiming, asOf, fromMS int64) *NoDecisionError {
	e := &NoDecisionError{AsOfMS: asOf, FromMS: fromMS, IntervalMS: t.Grid.Interval(), Reason: NoDecisionWindowHasNoData}
	switch aligned, ok := t.Grid.Floor(fromMS); {
	case fromMS > asOf:
		e.Reason = NoDecisionFromAfterAsOf
	case ok && aligned != fromMS:
		e.Reason = NoDecisionFromNotAligned
	}
	e.EarliestFromMS = t.alignedStart(min(fromMS, asOf-t.LeadMS))
	return e
}

// ScreenRequest asks for the funnel of a factor policy as of a time.
type ScreenRequest struct {
	Policy string // strategy id of the factor policy ("" = the only one)
	AsOf   string // as-of time, read like --timestart
	// From starts the preview replay ("" = DefaultScreenLookbackDays before AsOf). Recursive indicators (ema) carry
	// state from the start of the replay, so pass the start of the run to reproduce its selection exactly.
	From string
}

// ScreenName is one instrument of the funnel.
type ScreenName struct {
	SID    int32  `json:"sid"`
	Symbol string `json:"symbol"`
}

// ScreenStepPreview is the funnel after one step: counts and the names left (rank order after the rank step).
type ScreenStepPreview struct {
	Name      string       `json:"name"`
	Kind      string       `json:"kind"`
	Expr      string       `json:"expr,omitempty"`
	Remaining int          `json:"remaining"`
	Dropped   int          `json:"dropped"`
	Invalid   int          `json:"invalid"`
	Names     []ScreenName `json:"names"`
}

// ScreenPreview is the result of `screen`: the funnel the policy applies at the last decision at or before the
// as-of time. The decision is computed by the same session as a run, from data visible at that time only.
type ScreenPreview struct {
	SchemaVersion  int                 `json:"schema_version"`
	Policy         string              `json:"policy"`
	AsOfMS         int64               `json:"as_of_ms"`
	DecisionTimeMS int64               `json:"decision_time_ms"`
	Steps          []ScreenStepPreview `json:"steps"`
	Selected       []ScreenName        `json:"selected"`
}

// alignedStart is the decision period boundary at or before ms; ms itself when the grid has none there.
func (t sessionTiming) alignedStart(ms int64) int64 {
	if at, ok := t.Grid.Floor(ms); ok {
		return at
	}
	return ms
}

// QueryScreen replays the policy up to the as-of time and reports the funnel of the last decision at or before it
// with the instruments left after every step. It is read-only and sees no data after the as-of time: the replay
// window ends there and the first later decision ends it.
func QueryScreen(ctx context.Context, opts RunOptions, req ScreenRequest) (*ScreenPreview, error) {
	if req.AsOf == "" {
		return nil, errors.New("screen: --asof is required")
	}
	// the as-of time resolves with the configuration's timezone: load once with it as the start
	probe := opts
	// the end equals the start: an open end would default to now and make an as-of in the future an invalid range
	probe.Load.TimeStart, probe.Load.TimeEnd, probe.Load.TimeRange = req.AsOf, req.AsOf, ""
	probeSpec, loadErr := probe.loadSpec()
	if loadErr != nil {
		return nil, loadErr
	}
	tr := probeSpec.View().TimeRange
	if tr == nil {
		return nil, errors.New("screen: the as-of time did not resolve")
	}
	asOf := tr.StartMS
	// the timing of the policy is resolved first: a configuration without a factor policy fails here, before the replay
	timing, err := (factorSession{Policy: req.Policy}).timing(probe)
	if err != nil {
		return nil, err
	}
	from := req.From
	fromMS := int64(0)
	if from == "" {
		// the decision grid of a replay starts at its start: align it to the period boundary before the first decision
		fromMS = timing.alignedStart(asOf - timing.LeadMS - DefaultScreenLookbackDays*86_400_000)
		from = rfc3339MS(fromMS)
	} else {
		fromProbe := opts
		fromProbe.Load.TimeStart, fromProbe.Load.TimeEnd, fromProbe.Load.TimeRange = from, "", ""
		fromSpec, fromErr := fromProbe.loadSpec()
		if fromErr != nil {
			return nil, fromErr
		}
		if fromRange := fromSpec.View().TimeRange; fromRange != nil {
			fromMS = fromRange.StartMS
		}
	}
	if fromMS > asOf {
		// the replay window [from, as-of] would be an invalid time range: answer with the designed reason instead
		return nil, noDecision(timing, asOf, fromMS)
	}
	opts.Load.TimeStart, opts.Load.TimeEnd, opts.Load.TimeRange = from, rfc3339MS(asOf), ""
	out := &ScreenPreview{SchemaVersion: ScreenPreviewSchemaVersion, AsOfMS: asOf, Steps: []ScreenStepPreview{}, Selected: []ScreenName{}}
	var report *screen.Report
	incomplete := false // every step of the replay lacked complete input bars
	session := factorSession{Policy: req.Policy, Adjust: func(c *runner.Config) error {
		out.Policy = c.StrategyID
		if c.Screen == nil {
			return ErrNoScreen
		}
		detail := *c.Screen
		detail.Detail = true
		c.Screen = &detail
		return nil
	}}
	symbols, err := replayFactorLines(ctx, opts, session, func(line []byte) error {
		if !bytes.HasPrefix(line, []byte(`{"Kind":"decision"`)) {
			if bytes.HasPrefix(line, []byte(`{"Kind":"run-completed"`)) {
				var done struct {
					Result struct{ Decisions, Incomplete int }
				}
				if json.Unmarshal(line, &done) == nil {
					incomplete = done.Result.Decisions == 0 && done.Result.Incomplete > 0
				}
			}
			return nil
		}
		var event struct {
			DecisionTime int64
			Diagnostics  []struct{ Code, Detail string }
		}
		if err := json.Unmarshal(line, &event); err != nil {
			return err
		}
		if event.DecisionTime > asOf {
			return ErrStopReplay // nothing after the as-of time is read
		}
		for _, d := range event.Diagnostics {
			if d.Code != screen.DiagnosticCode {
				continue
			}
			var r screen.Report
			if err := json.Unmarshal([]byte(d.Detail), &r); err != nil {
				return err
			}
			report = &r
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if report == nil {
		nd := noDecision(timing, asOf, fromMS)
		if incomplete && nd.Reason == NoDecisionWindowHasNoData {
			nd.Reason = NoDecisionIncompleteInputs
		}
		return nil, nd
	}
	name := func(sid int32) ScreenName { return ScreenName{SID: sid, Symbol: symbols[sid]} }
	names := func(sids []int32) []ScreenName {
		list := make([]ScreenName, 0, len(sids))
		for _, sid := range sids {
			list = append(list, name(sid))
		}
		return list
	}
	out.DecisionTimeMS = report.DecisionTime
	for _, s := range report.Steps {
		out.Steps = append(out.Steps, ScreenStepPreview{Name: s.Name, Kind: s.Kind, Expr: s.Expr, Remaining: s.Remaining, Dropped: s.Dropped, Invalid: s.Invalid, Names: names(s.SIDs)})
	}
	out.Selected = names(report.Selected)
	return out, nil
}
