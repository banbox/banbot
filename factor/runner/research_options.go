package runner

import (
	"fmt"
	"slices"
	"strconv"

	fcore "github.com/banbox/banbot/factor/core"
	"github.com/banbox/banbot/factor/research"
	fstore "github.com/banbox/banbot/factor/store"
)

// Bounds of the execution-delay scan: every lag keeps one frozen frame alive.
const (
	MaxResearchLags = 32
	MaxResearchLag  = 1000
)

// ResearchGroup names the DataSeries field that holds each instrument's group (sector, board...). It binds like
// the source/field of the expression group.demean(x, "source", "field"), sampled as-of at every decision.
type ResearchGroup struct {
	Source string `json:"source"`
	Field  string `json:"field"`
}

// NormalizeLags returns the lags sorted and without duplicates.
func NormalizeLags(lags []int) []int {
	out := slices.Clone(lags)
	slices.Sort(out)
	return slices.Compact(out)
}

// validateResearchOptions checks the evaluation settings that only shape the report.
func (o OutputConfig) validateResearchOptions() error {
	if err := research.ValidateQuantiles(o.ResearchQuantiles); err != nil {
		return err
	}
	lags := NormalizeLags(o.ResearchLags)
	if len(lags) > MaxResearchLags {
		return fmt.Errorf("runner: research lags allow at most %d distinct values, got %d", MaxResearchLags, len(lags))
	}
	for _, lag := range lags {
		if lag < 1 || lag > MaxResearchLag {
			return fmt.Errorf("runner: research lag must be between 1 and %d decisions, got %d", MaxResearchLag, lag)
		}
	}
	if g := o.ResearchGroup; g != nil && (g.Source == "" || g.Field == "") {
		return fmt.Errorf("runner: research group needs both source and field (got source %q, field %q): name the DataSeries field that holds each instrument's group", g.Source, g.Field)
	}
	return nil
}

// groupInput is the as-of stream of the group field, as group.demean would declare it for the plan timeframe.
func (c Config) groupInput(timeframe string) *fcore.ScopedInputSpec {
	g := c.ResearchGroup
	if g == nil {
		return nil
	}
	return &fcore.ScopedInputSpec{InputSpec: fcore.InputSpec{Source: g.Source, TimeFrame: timeframe, AsOfLatest: true, Fields: []string{g.Field}}, AllAssets: true}
}

// ResearchInputs are the plan's scoped inputs plus the stream of the research group field, which no expression
// has to use. Storage assembly subscribes to exactly this list.
func (c Config) ResearchInputs(plan *fcore.Plan) []fcore.ScopedInputSpec {
	inputs := plan.ScopedInputs()
	extra := c.groupInput(plan.TimeFrame())
	if extra == nil {
		return inputs
	}
	for i := range inputs {
		in := &inputs[i]
		if in.Source == extra.Source && in.TimeFrame == extra.TimeFrame {
			in.AllAssets = true
			in.Fields = slices.Compact(slices.Sorted(slices.Values(append(slices.Clone(in.Fields), extra.Fields...))))
			return inputs
		}
	}
	return append(inputs, *extra)
}

// unclosedBar mirrors the snapshot's as-of rule: a bar still open at the grid is not yet a value.
func unclosedBar(r *fstore.VersionRecord, grid int64) bool {
	if r.Series.TimeFrame == "event" {
		return false
	}
	return !r.Series.Closed || r.Series.EndMS > 0 && r.Series.EndMS > grid
}

// groupName renders a group value readably; NULL and empty names are not groups.
func groupName(v any) (string, bool) {
	switch x := v.(type) {
	case nil:
		return "", false
	case string:
		return x, x != ""
	case float64:
		return strconv.FormatFloat(x, 'g', -1, 64), true
	case float32:
		return strconv.FormatFloat(float64(x), 'g', -1, 32), true
	case []byte:
		return string(x), len(x) > 0
	}
	return fmt.Sprint(v), true
}

// decisionGroups reads the group of every evaluated instrument from the rows visible at the decision. The group
// stream is not a snapshot requirement: a missing, late or stale row only leaves the instrument unlabeled and can
// never make a snapshot incomplete, so the group cannot change a decision.
func (rt *replayRun) decisionGroups(visible []fstore.VersionRecord, grid int64, evaluation []int32) map[int32]string {
	g := rt.c.ResearchGroup
	if g == nil {
		return nil
	}
	tf := rt.plan.TimeFrame()
	rows := make(map[int32]map[string]any)
	for i := range visible {
		r := &visible[i]
		if r.Series.Source != g.Source || r.Series.TimeFrame != tf || unclosedBar(r, grid) {
			continue
		}
		rows[r.Series.Sid] = r.Series.Values
	}
	out := make(map[int32]string, len(evaluation))
	for _, sid := range evaluation {
		if name, ok := groupName(rows[sid][g.Field]); ok {
			out[sid] = name
		}
	}
	return out
}

// lagRing keeps the factor columns of the last n decisions. The columns are the frame clones the runner already
// makes; nothing in them is mutated afterwards.
type lagRing struct {
	lags  []int
	slots []map[string]map[int32]fcore.Numeric
	count int
}

func newLagRing(lags []int) *lagRing {
	lags = NormalizeLags(lags)
	if len(lags) == 0 {
		return nil
	}
	return &lagRing{lags: lags, slots: make([]map[string]map[int32]fcore.Numeric, lags[len(lags)-1])}
}

// lagged lists the columns of every configured lag that already has that many earlier decisions.
func (r *lagRing) lagged() []research.LaggedColumns {
	if r == nil {
		return nil
	}
	out := make([]research.LaggedColumns, 0, len(r.lags))
	for _, lag := range r.lags {
		if r.count >= lag {
			out = append(out, research.LaggedColumns{Lag: lag, Columns: r.slots[(r.count-lag)%len(r.slots)]})
		}
	}
	return out
}

// push records the columns of the decision just tracked.
func (r *lagRing) push(columns map[string]map[int32]fcore.Numeric) {
	if r == nil {
		return
	}
	r.slots[r.count%len(r.slots)] = columns
	r.count++
}
