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
// warm-up lead of the plan) when the request names no start.
const DefaultScreenLookbackDays = 30

// ErrNoScreen reports a factor policy without a `screen` section.
var ErrNoScreen = errors.New("the factor policy has no screen section")

// ErrNoDecision reports an as-of time before the first decision of the replay.
var ErrNoDecision = errors.New("no decision at or before the as-of time")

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

// QueryScreen replays the policy up to the as-of time and reports the funnel of the last decision at or before it
// with the instruments left after every step. It is read-only and sees no data after the as-of time: the replay
// window ends there and the first later decision ends it.
func QueryScreen(ctx context.Context, opts RunOptions, req ScreenRequest) (*ScreenPreview, error) {
	if req.AsOf == "" {
		return nil, errors.New("screen: --asof is required")
	}
	// the as-of time resolves with the configuration's timezone: load once with it as the start
	probe := opts
	probe.Load.TimeStart, probe.Load.TimeEnd, probe.Load.TimeRange = req.AsOf, "", ""
	probeSpec, loadErr := probe.loadSpec()
	if loadErr != nil {
		return nil, loadErr
	}
	tr := probeSpec.View().TimeRange
	if tr == nil {
		return nil, errors.New("screen: the as-of time did not resolve")
	}
	asOf := tr.StartMS
	from := req.From
	if from == "" {
		lead, err := (factorSession{Policy: req.Policy}).leadMS(probe)
		if err != nil {
			return nil, err
		}
		from = rfc3339MS(asOf - lead - DefaultScreenLookbackDays*86_400_000)
	}
	opts.Load.TimeStart, opts.Load.TimeEnd, opts.Load.TimeRange = from, rfc3339MS(asOf), ""
	out := &ScreenPreview{SchemaVersion: ScreenPreviewSchemaVersion, AsOfMS: asOf, Steps: []ScreenStepPreview{}, Selected: []ScreenName{}}
	var report *screen.Report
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
		return nil, fmt.Errorf("%w (%d)", ErrNoDecision, asOf)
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
